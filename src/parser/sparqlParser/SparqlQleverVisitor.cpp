// Copyright 2021 - 2025, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "parser/sparqlParser/SparqlQleverVisitor.h"

#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_split.h>
#include <absl/time/time.h>

#include <ctre-unicode.hpp>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "backports/StartsWithAndEndsWith.h"
#include "engine/SpatialJoinConfig.h"
#include "engine/sparqlExpressions/BlankNodeExpression.h"
#include "engine/sparqlExpressions/CountStarExpression.h"
#include "engine/sparqlExpressions/ExistsExpression.h"
#include "engine/sparqlExpressions/GroupConcatExpression.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/NowDatetimeExpression.h"
#include "engine/sparqlExpressions/PrefixMatchExpression.h"
#include "engine/sparqlExpressions/RandomExpression.h"
#include "engine/sparqlExpressions/RegexExpression.h"
#include "engine/sparqlExpressions/RelationalExpressions.h"
#include "engine/sparqlExpressions/SampleExpression.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/StdevExpression.h"
#include "engine/sparqlExpressions/UuidExpressions.h"
#include "generated/SparqlAutomaticParser.h"
#include "global/Constants.h"
#include "global/RuntimeParameters.h"
#include "index/TripleComponentConversions.h"
#include "parser/GraphPatternOperation.h"
#include "parser/MagicServiceIriConstants.h"
#include "parser/MagicServiceQuery.h"
#include "parser/MaterializedViewQuery.h"
#include "parser/NamedCachedResult.h"
#include "parser/PathQuery.h"
#include "parser/Quads.h"
#include "parser/RdfParser.h"
#include "parser/SpatialQuery.h"
#include "parser/TextSearchQuery.h"
#include "parser/TokenizerCtre.h"
#include "rdfTypes/GeometryInfo.h"
#include "rdfTypes/Variable.h"
#include "util/Algorithm.h"
#include "util/StringUtils.h"
#include "util/TransparentFunctors.h"
#include "util/TypeIdentity.h"
#include "util/antlr/GenerateAntlrExceptionMetadata.h"

namespace {
// CTRE regex pattern for C++17 compatibility
constexpr ctll::fixed_string iriSchemeRegex = "<[A-Za-z]*[A-Za-z0-9+-.]:";

// Return true iff `lit` is a WKT literal that is invalid according to the
// strict WKT parsing mode.
bool isInvalidWkt(const ad_utility::triple_component::Literal& lit) {
  return lit.hasDatatype() && lit.getDatatype() == GEO_WKT_LITERAL &&
         !ad_utility::GeometryInfo::isValidWktStrict(
             lit.toStringRepresentation());
}

// Error message for an invalid WKT literal passed to a geo function.
std::string invalidWktMessage(
    const ad_utility::triple_component::Literal& lit) {
  return absl::StrCat("Invalid WKT literal given to a GeoSPARQL function: ",
                      lit.toStringRepresentation());
}
}  // namespace

using namespace ad_utility::sparql_types;
using namespace ad_utility::use_type_identity;
using namespace sparqlExpression;
using namespace updateClause;
using ExpressionPtr = sparqlExpression::SparqlExpression::Ptr;
using SparqlExpressionPimpl = sparqlExpression::SparqlExpressionPimpl;
using SelectClause = parsedQuery::SelectClause;
using GraphPattern = parsedQuery::GraphPattern;
using Bind = parsedQuery::Bind;
using Values = parsedQuery::Values;
using BasicGraphPattern = parsedQuery::BasicGraphPattern;
using GraphPatternOperation = parsedQuery::GraphPatternOperation;
using SparqlValues = parsedQuery::SparqlValues;

using Visitor = SparqlQleverVisitor;
using Parser = SparqlAutomaticParser;

namespace {
const ad_utility::triple_component::Iri a =
    ad_utility::triple_component::Iri::fromIriref(
        "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>");

PropertyPath iriToPath(std::string_view iriref) {
  return PropertyPath::fromIri(
      ad_utility::triple_component::Iri::fromIriref(iriref));
}

// The predicate `rdf:reifies` of RDF 1.2 and the internal predicates that link
// a triple term to its components, as predicates of a triple pattern.
const PropertyPath rdfReifies =
    iriToPath("<http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies>");
const PropertyPath tripleTermSubject = iriToPath(TRIPLE_TERM_SUBJECT_PREDICATE);
const PropertyPath tripleTermPredicate =
    iriToPath(TRIPLE_TERM_PREDICATE_PREDICATE);
const PropertyPath tripleTermObject = iriToPath(TRIPLE_TERM_OBJECT_PREDICATE);
}  // namespace

namespace {
// Call `function` with `argList[Idxs]...`, moved. Used by
// `createNaryExpression` below to turn a compile-time `N` into that many moved
// arguments.
template <typename F, size_t... Idxs>
ExpressionPtr invokeWithMovedArgs(F& function, ql::span<ExpressionPtr> argList,
                                  std::index_sequence<Idxs...>) {
  return function(std::move(argList[Idxs])...);
}

// Factory for a callable that creates a `SparqlExpression` with exactly `N`
// children taken from `argList`, after checking the number of arguments via
// `checkNumArgs`. Used by `Visitor::processIriFunctionCall` to avoid
// duplicating this logic for every fixed arity (unary, binary, ternary, ...).
template <size_t N, typename ArgList, typename CheckNumArgs>
auto createNaryExpression(ArgList& argList, CheckNumArgs& checkNumArgs) {
  return [&argList, &checkNumArgs](auto function) {
    checkNumArgs(N);
    return invokeWithMovedArgs(function, argList,
                               std::make_index_sequence<N>{});
  };
}
}  // namespace

// _____________________________________________________________________________
Variable Visitor::getNewInternalVariable() {
  return Variable{
      absl::StrCat(QLEVER_INTERNAL_VARIABLE_PREFIX, numInternalVariables_++)};
}

// _____________________________________________________________________________
auto Visitor::makeInternalVariableGenerator() {
  return [this]() { return getNewInternalVariable(); };
}

// _____________________________________________________________________________
BlankNode Visitor::newBlankNode() {
  std::string label = std::to_string(_blankNodeCounter);
  _blankNodeCounter++;
  // true means automatically generated
  return {true, std::move(label)};
}

// _____________________________________________________________________________
GraphTerm Visitor::newBlankNodeOrVariable() {
  if (treatBlankNodesAs_ == TreatBlankNodesAs::BlankNodes) {
    return GraphTerm{newBlankNode()};
  } else {
    AD_CORRECTNESS_CHECK(treatBlankNodesAs_ ==
                         TreatBlankNodesAs::InternalVariables);
    return getNewInternalVariable();
  }
}

// _____________________________________________________________________________
Variable Visitor::blankNodeToInternalVariable(std::string_view blankNode) {
  AD_CONTRACT_CHECK(ql::starts_with(blankNode, "_:"));
  return Variable{absl::StrCat(QLEVER_INTERNAL_BLANKNODE_VARIABLE_PREFIX,
                               blankNode.substr(2))};
}

// _____________________________________________________________________________
void Visitor::checkBlankNodeLabelIsNotReusedAcrossBasicGraphPatterns(
    const std::string& label, const antlr4::ParserRuleContext* ctx) {
  // If the label was already used in the current basic graph pattern, then this
  // is a legal repetition and there is nothing to do. Otherwise it must not
  // have been used anywhere else in the query before.
  if (blankNodeLabelsInCurrentBasicGraphPattern_.insert(label).second &&
      !allBlankNodeLabels_.insert(label).second) {
    reportError(
        ctx,
        absl::StrCat("The blank node label \"", label,
                     "\" may not be used in more than one basic graph "
                     "pattern. Consistently replace that label by a variable "
                     "if you want the occurrences to match, or by distinct "
                     "variables or blank node labels if not."));
  }
}

// _____________________________________________________________________________
std::string Visitor::getOriginalInputForContext(
    const antlr4::ParserRuleContext* context) {
  const auto& fullInput = context->getStart()->getInputStream()->toString();
  size_t posBeg = context->getStart()->getStartIndex();
  size_t posEnd = context->getStop()->getStopIndex();
  // Note that `getUTF8Substring` returns a `std::string_view`. We copy this to
  // a `std::string` because it's not clear whether the original string still
  // exists when the result of this call is used. Not performance-critical.
  return std::string{
      ad_utility::getUTF8Substring(fullInput, posBeg, posEnd - posBeg + 1)};
}

// _____________________________________________________________________________
std::string Visitor::currentTimeAsXsdString() {
  return absl::FormatTime("%Y-%m-%dT%H:%M:%E3S%Ez", absl::Now(),
                          absl::LocalTimeZone());
}

// ___________________________________________________________________________
void Visitor::checkGeoFunctionArgs(ql::span<const ExpressionPtr> args,
                                   const antlr4::ParserRuleContext* ctx) {
  // Without the runtime parameter, invalid WKT literals are not an error here,
  // but only make the geo function evaluate to UNDEF.
  if (!getRuntimeParameter<&RuntimeParameters::throwOnInvalidWkt_>()) {
    return;
  }
  for (const auto& arg : args) {
    if (auto var = arg->getVariableOrNullopt()) {
      geoFunctionArgVariables_.insert(std::move(var).value());
    } else if (auto lit = dynamic_cast<
                   const sparqlExpression::StringLiteralExpression*>(
                   arg.get())) {
      if (isInvalidWkt(lit->value())) {
        reportError(ctx, invalidWktMessage(lit->value()));
      }
    }
  }
}

// ___________________________________________________________________________
void Visitor::checkWktInValues(ql::span<const GraphPatternOperation> ops,
                               const antlr4::ParserRuleContext* ctx) const {
  // Always empty if the runtime parameter `throw-on-invalid-wkt` is not set.
  if (geoFunctionArgVariables_.empty()) {
    return;
  }
  for (const auto& op : ops) {
    const auto* values = std::get_if<Values>(&op);
    if (values == nullptr) {
      continue;
    }
    const auto& [variables, rows] = values->_inlineValues;
    for (size_t col = 0; col < variables.size(); ++col) {
      if (!geoFunctionArgVariables_.contains(variables[col])) {
        continue;
      }
      for (const auto& row : rows) {
        if (row[col].isLiteral() && isInvalidWkt(row[col].getLiteral())) {
          reportError(ctx, invalidWktMessage(row[col].getLiteral()));
        }
      }
    }
  }
}

// ___________________________________________________________________________
ExpressionPtr Visitor::processIriFunctionCall(
    const TripleComponent::Iri& iri, qlm::vector<ExpressionPtr> argList,
    bool distinct, const antlr4::ParserRuleContext* ctx) {
  std::string_view functionName = iri.getContent();
  std::string_view prefixName;

  // Only a custom aggregate may have `DISTINCT` before its argument list
  // (SPARQL 1.1 grammar note 15), and `ql:stdev` is currently the only one.
  if (distinct && functionName != absl::StrCat(QL_PREFIX.second, "stdev")) {
    reportNotSupported(ctx,
                       "DISTINCT for the argument list of an IRI function "
                       "that is not an aggregate is");
  }
  // Helper lambda that checks if `functionName` starts with the given prefix.
  // If yes, remove the prefix from `functionName` and set
  // `prefixName` to the short name of the prefix; see `global/Constants.h`.
  auto checkPrefix = [&functionName, &prefixName](
                         std::pair<std::string_view, std::string_view> prefix) {
    if (ql::starts_with(functionName, prefix.second)) {
      prefixName = prefix.first;
      functionName.remove_prefix(prefix.second.size());
      return true;
    } else {
      return false;
    }
  };

  // Helper lambda that checks the number of arguments and throws an error
  // if it's not right. The `functionName` and `prefixName` are used for the
  // error message.
  auto checkNumArgs = [&argList, &ctx, &functionName,
                       &prefixName](size_t numArgs) {
    static std::array<std::string, 6> wordForNumArgs = {
        "no", "one", "two", "three", "four", "five"};
    if (argList.size() != numArgs) {
      reportError(ctx, absl::StrCat("Function ", prefixName, ":", functionName,
                                    " takes ",
                                    numArgs < 5 ? wordForNumArgs[numArgs]
                                                : std::to_string(numArgs),
                                    numArgs == 1 ? " argument" : " arguments"));
    }
  };

  using namespace sparqlExpression;
  // Create `SparqlExpression`s with a fixed number of children, checking the
  // number of arguments beforehand.
  auto createUnary = createNaryExpression<1>(argList, checkNumArgs);
  auto createBinary = createNaryExpression<2>(argList, checkNumArgs);
  auto createTernary = createNaryExpression<3>(argList, checkNumArgs);
  // Create `SparqlExpression` with two or three children (currently used for
  // backward-compatible geof:distance function)
  auto createBinaryOrTernary =
      CPP_template_lambda(&argList)(typename F)(F function)(
          requires std::is_invocable_r_v<ExpressionPtr, F, ExpressionPtr,
                                         ExpressionPtr,
                                         std::optional<ExpressionPtr>>) {
    if (argList.size() == 2) {
      return function(std::move(argList[0]), std::move(argList[1]),
                      std::nullopt);
    } else if (argList.size() == 3) {
      return function(std::move(argList[0]), std::move(argList[1]),
                      std::move(argList[2]));
    } else {
      AD_THROW(
          "Incorrect number of arguments: two or optionally three required");
    }
  };

  using Ptr = sparqlExpression::SparqlExpression::Ptr;
  using UnaryFuncTable =
      std::unordered_map<std::string_view, absl::FunctionRef<Ptr(Ptr)>>;
  using BinaryFuncTable =
      std::unordered_map<std::string_view, absl::FunctionRef<Ptr(Ptr, Ptr)>>;

  // Geo functions.
  using enum ad_utility::BoundingCoordinate;
  static const UnaryFuncTable geoUnaryFuncs{
      {"longitude", &makeLongitudeExpression},
      {"latitude", &makeLatitudeExpression},
      {"centroid", &makeCentroidExpression},
      {"envelope", &makeEnvelopeExpression},
      {"geometryType", &makeGeometryTypeExpression},
      {"getSRID", &makeCrsTypeExpression},
      {"minX", &makeBoundingCoordinateExpression<MIN_X>},
      {"minY", &makeBoundingCoordinateExpression<MIN_Y>},
      {"maxX", &makeBoundingCoordinateExpression<MAX_X>},
      {"maxY", &makeBoundingCoordinateExpression<MAX_Y>},
      {"metricArea", &makeMetricAreaExpression},
      {"numGeometries", &makeNumGeometriesExpression},
      {"metricLength", &makeMetricLengthExpression},
      {"asGeoJSON", &makeAsGeoJsonExpression},
  };
  using enum SpatialJoinType::Enum;
  static const BinaryFuncTable geoBinaryFuncs{
      {"metricDistance", &makeMetricDistExpression},
      {"length", &makeLengthExpression},
      {"area", &makeAreaExpression},
      {"geometryN", &makeGeometryNExpression},
      {"transform", &makeTransformExpression},
      // Geometric relation functions
      {"sfIntersects", &makeGeoRelationExpression<INTERSECTS>},
      {"sfContains", &makeGeoRelationExpression<CONTAINS>},
      {"sfCovers", &makeGeoRelationExpression<COVERS>},
      {"sfCrosses", &makeGeoRelationExpression<CROSSES>},
      {"sfTouches", &makeGeoRelationExpression<TOUCHES>},
      {"sfEquals", &makeGeoRelationExpression<EQUALS>},
      {"sfOverlaps", &makeGeoRelationExpression<OVERLAPS>},
      {"sfWithin", &makeGeoRelationExpression<WITHIN>}};
  if (checkPrefix(GEOF_PREFIX)) {
    checkGeoFunctionArgs(argList, ctx);
    if (functionName == "distance") {
      return createBinaryOrTernary(&makeDistWithUnitExpression);
    } else if (functionName == "relate") {
      return createTernary(&makeDe9imRelationExpression);
    } else if (ad_utility::contains(geoUnaryFuncs, functionName)) {
      return createUnary(geoUnaryFuncs.at(functionName));
    } else if (ad_utility::contains(geoBinaryFuncs, functionName)) {
      return createBinary(geoBinaryFuncs.at(functionName));
    }
  }

  // Math functions.
  static const UnaryFuncTable mathFuncs{
      {"log", &makeLogExpression},   {"exp", &makeExpExpression},
      {"sqrt", &makeSqrtExpression}, {"sin", &makeSinExpression},
      {"cos", &makeCosExpression},   {"tan", &makeTanExpression},
  };
  if (checkPrefix(MATH_PREFIX)) {
    if (ad_utility::contains(mathFuncs, functionName)) {
      return createUnary(mathFuncs.at(functionName));
    } else if (functionName == "pow") {
      return createBinary(&makePowExpression);
    }
  }

  // XSD conversion functions.
  static const UnaryFuncTable convertFuncs{
      {"integer", &makeConvertToIntExpression},
      {"int", &makeConvertToIntExpression},
      {"decimal", &makeConvertToDecimalExpression},
      {"double", &makeConvertToDoubleExpression},
      // We currently don't have a float type, so we just convert to double.
      {"float", &makeConvertToDoubleExpression},
      {"boolean", &makeConvertToBooleanExpression},
      {"string", &makeConvertToStringExpression},
      {"dateTime", &makeConvertToDateTimeExpression},
      {"date", &makeConvertToDateExpression},
  };
  if (checkPrefix(XSD_PREFIX) &&
      ad_utility::contains(convertFuncs, functionName)) {
    return createUnary(convertFuncs.at(functionName));
  }

  // QLever-internal functions.
  //
  // NOTE: Predicates like `ql:has-predicate` etc. are handled elsewhere.
  static const UnaryFuncTable unaryInternalFuncs{
      {"envelopeLowerLeft", &makeEnvelopeLowerLeftExpression},
      {"envelopeUpperRight", &makeEnvelopeUpperRightExpression},
      {"geometryStoreId", &makeGeometryStoreIdExpression},
      {"isGeoPoint", &makeIsGeoPointExpression},
      {"isEncodedIri", &makeIsEncodedIriExpression},
      {"toEpoch", &makeToEpochExpression},
  };
  if (checkPrefix(QL_PREFIX)) {
    if (ql::starts_with(functionName, "envelope") ||
        functionName == "geometryStoreId" ||
        functionName == "simplifyGeometry") {
      checkGeoFunctionArgs(argList, ctx);
    }
    if (ad_utility::contains(unaryInternalFuncs, functionName)) {
      return createUnary(unaryInternalFuncs.at(functionName));
    } else if (functionName == "prefix-match") {
      return createBinary(&makePrefixMatchExpression);
    } else if (functionName == "simplifyGeometry") {
      return createBinary(&makeSimplifyGeometryExpression);
    } else if (functionName == "stdev") {
      // Alias for the non-standard `STDEV` aggregate.
      return createUnary([distinct](Ptr child) -> Ptr {
        return std::make_unique<StdevExpression>(distinct, std::move(child));
      });
    }
  }

  if (getRuntimeParameter<&RuntimeParameters::syntaxTestMode_>()) {
    // In the syntax test mode we silently create an expression that always
    // returns `UNDEF`.
    return std::make_unique<sparqlExpression::IdExpression>(
        Id::makeUndefined());
  } else {
    // If none of the above matched, report unknown function.
    reportNotSupported(ctx,
                       "Function \""s + iri.toStringRepresentation() + "\" is");
  }
}

void Visitor::addVisibleVariable(Variable var) {
  visibleVariables_.emplace_back(std::move(var));
}

// ___________________________________________________________________________
template <typename List>
PathObjectPairs joinPredicateAndObject(const VarOrPath& predicate,
                                       List objectList) {
  return objectList.first | ql::views::transform([&predicate](auto& object) {
           return PathObjectPairs::value_type{predicate, std::move(object)};
         }) |
         ::ranges::to_vector;
}

// ___________________________________________________________________________
template <typename Context>
SparqlExpressionPimpl Visitor::visitExpressionPimpl(Context* ctx) {
  return {visit(ctx), getOriginalInputForContext(ctx)};
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::QueryContext* ctx) {
  // The prologue (BASE and PREFIX declarations)  only affects the internal
  // state of the visitor.
  visit(ctx->prologue());
  // The definitions of named subqueries also only affect the internal state.
  // They are visited in the order in which they appear, so a definition can
  // `INCLUDE` previously defined named subqueries.
  visitVector(ctx->namedSubqueryDefinition());
  // The trailing `VALUES` clause is joined before the projection, so its
  // variables are also selected by `SELECT *`. The SPARQL 1.1 spec is vague
  // here, see https://github.com/w3c/rdf-tests/issues/381 for details.
  postQueryValues_ = visit(ctx->valuesClause());
  auto query =
      visitAlternative<ParsedQuery>(ctx->selectQuery(), ctx->constructQuery(),
                                    ctx->describeQuery(), ctx->askQuery());
  AD_CORRECTNESS_CHECK(!postQueryValues_.has_value(),
                       "The trailing `VALUES` clause must be consumed by the "
                       "visitor of the respective query type.");

  query._originalString = ctx->getStart()->getInputStream()->toString();
  for (const auto& warning : warningsForEveryOperation_) {
    query.addWarning(warning);
  }

  return query;
}

// ____________________________________________________________________________________
void SparqlQleverVisitor::resetStateForMultipleUpdates() {
  // The following fields are not reset:
  // - prefixMap_ and baseIri_: prefixes carry over between chained updates
  // - datasetsAreFixed_: set for the whole request which can contain multiple
  // operations
  // - activeDatasetClauses_: if `datasetsAreFixed_` is true
  // - warningsForEveryOperation_: they apply to the whole request
  _blankNodeCounter = 0;
  numGraphPatterns_ = 0;
  visibleVariables_ = {};
  // When fixed datasets are given for a request (see SPARQL Protocol), these
  // cannot be changed by a SPARQL operation but are also constant for chained
  // updates.
  if (!datasetsAreFixed_) {
    activeDatasetClauses_ = {};
  }
  prologueString_ = {};
  parsedQuery_ = ParsedQuery{allocator()};
  treatBlankNodesAs_ = TreatBlankNodesAs::InternalVariables;
  allBlankNodeLabels_.clear();
  blankNodeLabelsInCurrentBasicGraphPattern_.clear();
}

// ____________________________________________________________________________________
SelectClause Visitor::visit(Parser::SelectClauseContext* ctx) {
  SelectClause select{allocator()};

  select.distinct_ = static_cast<bool>(ctx->DISTINCT());
  select.reduced_ = static_cast<bool>(ctx->REDUCED());

  if (ctx->asterisk) {
    select.setAsterisk();
  } else {
    select.setSelected(visitQlmVector(ctx->varOrAlias()));
  }
  return select;
}

// ____________________________________________________________________________________
VarOrAlias Visitor::visit(Parser::VarOrAliasContext* ctx) {
  return visitAlternative<VarOrAlias>(ctx->var(), ctx->alias());
}

// ____________________________________________________________________________________
Alias Visitor::visit(Parser::AliasContext* ctx) {
  // A SPARQL alias has only one child, namely the contents within
  // parentheses.
  return visit(ctx->aliasWithoutBrackets());
}

// ____________________________________________________________________________________
Alias Visitor::visit(Parser::AliasWithoutBracketsContext* ctx) {
  return {visitExpressionPimpl(ctx->expression()), visit(ctx->var())};
}

// ____________________________________________________________________________________
parsedQuery::BasicGraphPattern Visitor::toGraphPattern(
    const ad_utility::sparql_types::Triples& triples) const {
  parsedQuery::BasicGraphPattern pattern{{{}, allocator()}};
  pattern._triples.reserve(triples.size());
  auto toTripleComponent = [this](const auto& item) {
    using T = std::decay_t<decltype(item)>;
    namespace tc = ad_utility::triple_component;
    if constexpr (ad_utility::SimilarToAny<T, Variable, TripleComponent>) {
      return TripleComponent{item};
    } else if constexpr (ad_utility::isSimilar<T, BlankNode>) {
      // Blank Nodes in the pattern are to be treated as internal variables
      // inside WHERE.
      return TripleComponent{blankNodeToInternalVariable(item.toSparql())};
    } else if constexpr (ad_utility::isSimilar<T, Iri>) {
      // Try to encode the IRI first, otherwise use the standard conversion
      auto iriString = item.toSparql();
      if (auto encodedId = encodedIriManager_->encode(iriString)) {
        return TripleComponent{*encodedId};
      }
      return RdfStringParser<TurtleParser<TokenizerCtre>>::parseTripleObject(
          iriString);
    } else {
      static_assert(ad_utility::isSimilar<T, Literal>);
      return RdfStringParser<TurtleParser<TokenizerCtre>>::parseTripleObject(
          item.toSparql());
    }
  };
  auto toPredicate = [](const auto& item) -> VarOrPath {
    using T = std::decay_t<decltype(item)>;
    if constexpr (ad_utility::isSimilar<T, Variable>) {
      return item;
    } else if constexpr (ad_utility::isSimilar<T, Iri>) {
      return PropertyPath::fromIri(item);
    } else {
      static_assert(ad_utility::SimilarToAny<T, Literal, BlankNode>);
      // This case can only happen if there's a bug in the SPARQL parser.
      AD_THROW("Literals or blank nodes are not valid predicates.");
    }
  };
  for (const auto& triple : triples) {
    auto subject = triple.at(0).visit(toTripleComponent);
    auto predicate = triple.at(1).visit(toPredicate);
    auto object = triple.at(2).visit(toTripleComponent);
    pattern._triples.emplace_back(std::move(subject), std::move(predicate),
                                  std::move(object));
  }
  return pattern;
}

// ____________________________________________________________________________________
const parsedQuery::DatasetClauses& SparqlQleverVisitor::setAndGetDatasetClauses(
    const std::vector<DatasetClause>& clauses) {
  if (!datasetsAreFixed_) {
    activeDatasetClauses_ = parsedQuery::DatasetClauses::fromClauses(clauses);
  }
  return activeDatasetClauses_;
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::ConstructQueryContext* ctx) {
  ParsedQuery query{allocator()};
  query.datasetClauses_ =
      setAndGetDatasetClauses(visitVector(ctx->datasetClause()));
  if (ctx->constructTemplate()) {
    query._clause = visit(ctx->constructTemplate())
                        .value_or(parsedQuery::ConstructClause{allocator()});
    visitWhereClause(ctx->whereClause(), query);
  } else {
    // For `CONSTRUCT WHERE`, the CONSTRUCT template and the WHERE clause are
    // syntactically the same, so we keep the blank nodes, and convert them into
    // variables during `toGraphPattern`.
    auto cleanup = setBlankNodeTreatmentForScope(TreatBlankNodesAs::BlankNodes);
    query._clause = parsedQuery::ConstructClause{
        allocator(), visitOptional(ctx->triplesTemplate()).value_or(Triples{})};
    query._rootGraphPattern._graphPatterns.emplace_back(
        toGraphPattern(query.constructClause().triples_));
  }
  query.addSolutionModifiers(visit(ctx->solutionModifier()),
                             makeInternalVariableGenerator(),
                             std::exchange(postQueryValues_, std::nullopt));

  return query;
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::DescribeQueryContext* ctx) {
  auto describeClause =
      parsedQuery::Describe{{}, {}, parsedQuery::Subquery{allocator()}};
  auto describedResources = visitVector(ctx->varOrIri());

  // Convert the describe resources (variables or IRIs) from the format that the
  // parser delivers to the one that the `parsedQuery::Describe` struct expects.
  qlm::vector<Variable> describedVariables{allocator()};
  for (VarOrIri& resource : describedResources) {
    std::visit(ad_utility::OverloadCallOperator{
                   [&describeClause, &describedVariables](const Variable& var) {
                     describeClause.resources_.emplace_back(var);
                     describedVariables.push_back(var);
                   },
                   [&describeClause](const TripleComponent::Iri& iri) {
                     describeClause.resources_.emplace_back(iri);
                   }},
               resource);
  }

  // Parse the FROM and FROM NAMED clauses.
  describeClause.datasetClauses_ =
      setAndGetDatasetClauses(visitVector(ctx->datasetClause()));

  // Parse the WHERE clause and construct a SELECT query from it, which computes
  // the resources to describe. The solution modifiers and the trailing `VALUES`
  // clause belong to this query, because they apply to the solutions of the
  // WHERE clause and not to the triples of the description (SPARQL 1.1, sec. 15
  // and 16.4). For example, `LIMIT 1` describes the resources of one solution.
  //
  // NOTE: For `DESCRIBE *`, the query is a `SELECT *` while the solution
  // modifiers are added (so that a `GROUP BY` is rejected like for `SELECT *`),
  // and the visible variables are selected and described afterwards, when the
  // variables of the trailing `VALUES` clause are visible, too.
  visitWhereClause(ctx->whereClause(), parsedQuery_);
  auto& selectClause = parsedQuery_.selectClause();
  if (describedResources.empty()) {
    selectClause.setAsterisk();
  } else {
    selectClause.setSelected(std::move(describedVariables));
  }
  parsedQuery_.addSolutionModifiers(
      visit(ctx->solutionModifier()), makeInternalVariableGenerator(),
      std::exchange(postQueryValues_, std::nullopt));
  if (describedResources.empty()) {
    auto visibleVariables = selectClause.getVisibleVariables();
    ql::ranges::copy(visibleVariables,
                     std::back_inserter(describeClause.resources_));
    selectClause.setSelected(std::move(visibleVariables));
  }
  describeClause.whereClause_ = std::move(parsedQuery_);

  // Set up the final `ParsedQuery` object for the DESCRIBE query. The clause is
  // a CONSTRUCT query of the form `CONSTRUCT { ?subject ?predicate ?object} {
  // ... }`, with the `parsedQuery::Describe` object from above as the root
  // graph pattern.
  //
  // NOTE: The dataset clauses are stored once in `parsedQuery_.datasetClauses_`
  // (which pertains to the CONSTRUCT query that computes the result of the
  // DESCRIBE), and once in `parsedQuery_.describeClause_.datasetClauses_`
  // (which pertains to the SELECT query that computes the resources to be
  // described).
  parsedQuery_ = ParsedQuery{allocator()};
  parsedQuery_._rootGraphPattern._graphPatterns.emplace_back(
      std::move(describeClause));
  parsedQuery_.datasetClauses_ = activeDatasetClauses_;
  auto constructClause = ParsedQuery::ConstructClause{allocator()};
  using G = GraphTerm;
  using V = Variable;
  constructClause.triples_.push_back(
      std::array{G(V("?subject")), G(V("?predicate")), G(V("?object"))});
  parsedQuery_._clause = std::move(constructClause);

  return parsedQuery_;
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::AskQueryContext* ctx) {
  parsedQuery_._clause = ParsedQuery::AskClause{allocator()};
  parsedQuery_.datasetClauses_ =
      setAndGetDatasetClauses(visitVector(ctx->datasetClause()));
  visitWhereClause(ctx->whereClause(), parsedQuery_);
  // NOTE: It can make sense to have solution modifiers with an ASK query, for
  // example, a GROUP BY with a HAVING.
  auto getSolutionModifiers = [this, ctx]() {
    auto solutionModifiers = visit(ctx->solutionModifier());
    const auto& limitOffset = solutionModifiers.limitOffset_;
    if (!limitOffset.isUnconstrained() || limitOffset.textLimit_.has_value()) {
      reportError(
          ctx->solutionModifier(),
          "ASK queries may not contain LIMIT, OFFSET, or TEXTLIMIT clauses");
    }
    solutionModifiers.limitOffset_._limit = 1;
    return solutionModifiers;
  };
  parsedQuery_.addSolutionModifiers(
      getSolutionModifiers(), makeInternalVariableGenerator(),
      std::exchange(postQueryValues_, std::nullopt));
  return parsedQuery_;
}

// ____________________________________________________________________________________
DatasetClause Visitor::visit(Parser::DatasetClauseContext* ctx) {
  if (ctx->defaultGraphClause()) {
    return {visit(ctx->defaultGraphClause()), false};
  } else {
    AD_CORRECTNESS_CHECK(ctx->namedGraphClause());
    return {visit(ctx->namedGraphClause()), true};
  }
}

// ____________________________________________________________________________________
TripleComponent::Iri Visitor::visit(Parser::DefaultGraphClauseContext* ctx) {
  return visit(ctx->sourceSelector());
}

// ____________________________________________________________________________________
TripleComponent::Iri Visitor::visit(Parser::NamedGraphClauseContext* ctx) {
  return visit(ctx->sourceSelector());
}

// ____________________________________________________________________________________
TripleComponent::Iri Visitor::visit(Parser::SourceSelectorContext* ctx) {
  return visit(ctx->iri());
}

// ____________________________________________________________________________________
Variable Visitor::visit(Parser::VarContext* ctx) {
  // `false` for the second argument means: The variable name is already
  // validated by the grammar, no need to check it again (which would lead to an
  // infinite loop here).
  return Variable{ctx->getText(), false};
}

// ____________________________________________________________________________________
GraphPatternOperation Visitor::visit(Parser::BindContext* ctx) {
  Variable target = visit(ctx->var());
  if (ad_utility::contains(visibleVariables_, target)) {
    reportError(
        ctx,
        absl::StrCat(
            "The target variable ", target.name(),
            " of an AS clause was already used before in the query body."));
  }

  auto expression = visitExpressionPimpl(ctx->expression());
  throwIfContainsAggregate(ctx, expression, "BIND");
  warnOrThrowIfUnboundVariables(ctx, expression, "BIND");
  addVisibleVariable(target);
  return GraphPatternOperation{Bind{std::move(expression), std::move(target)}};
}

// ____________________________________________________________________________________
GraphPatternOperation Visitor::visit(Parser::InlineDataContext* ctx) {
  Values values = visit(ctx->dataBlock());
  for (const auto& variable : values._inlineValues._variables) {
    addVisibleVariable(variable);
  }
  return GraphPatternOperation{std::move(values)};
}

// ____________________________________________________________________________________
Values Visitor::visit(Parser::DataBlockContext* ctx) {
  return visitAlternative<Values>(ctx->inlineDataOneVar(),
                                  ctx->inlineDataFull());
}

// ____________________________________________________________________________________
std::optional<Values> Visitor::visit(Parser::ValuesClauseContext* ctx) {
  return visitOptional(ctx->dataBlock());
}

// ____________________________________________________________________________
std::vector<ParsedQuery> Visitor::visit(Parser::UpdateContext* ctx) {
  std::vector<ParsedQuery> updates{};

  AD_CORRECTNESS_CHECK(ctx->prologue().size() >= ctx->update1().size());
  for (size_t i = 0; i < ctx->update1().size(); ++i) {
    // The prologue (BASE and PREFIX declarations) only affects the internal
    // state of the visitor. The standard mentions that prefixes are shared
    // between consecutive updates.
    visit(ctx->prologue(i));
    auto thisUpdates = visit(ctx->update1(i));
    // The string representation of the Update is from the beginning of that
    // updates prologue to the end of the update. The `;` between queries is
    // ignored in the string representation.
    const size_t updateStartPos = ctx->prologue(i)->getStart()->getStartIndex();
    const size_t updateEndPos = ctx->update1(i)->getStop()->getStopIndex();
    auto updateStringRepr = std::string{ad_utility::getUTF8Substring(
        ctx->getStart()->getInputStream()->toString(), updateStartPos,
        updateEndPos - updateStartPos + 1)};
    // Many graph management operations are desugared into multiple updates. We
    // set the string representation of the graph management operation for all
    // the simple update operations.
    ql::ranges::for_each(
        thisUpdates, [this, &updateStringRepr](ParsedQuery& update) {
          update._originalString = updateStringRepr;
          for (const auto& warning : warningsForEveryOperation_) {
            update.addWarning(warning);
          }
        });
    ad_utility::appendVector(updates, thisUpdates);
    resetStateForMultipleUpdates();
  }

  return updates;
}

// ____________________________________________________________________________________
std::vector<ParsedQuery> Visitor::visit(Parser::Update1Context* ctx) {
  if (ctx->deleteWhere() || ctx->modify() || ctx->clear() || ctx->drop() ||
      ctx->create() || ctx->copy() || ctx->move() || ctx->add() ||
      ctx->load()) {
    return visitAlternative<std::vector<ParsedQuery>>(
        ctx->deleteWhere(), ctx->modify(), ctx->clear(), ctx->drop(),
        ctx->create(), ctx->copy(), ctx->move(), ctx->add(), ctx->load());
  }
  AD_CORRECTNESS_CHECK(ctx->insertData() || ctx->deleteData());
  parsedQuery_._clause = parsedQuery::UpdateClause{
      allocator(),
      visitAlternative<GraphUpdate>(ctx->insertData(), ctx->deleteData())};
  parsedQuery_.datasetClauses_ = activeDatasetClauses_;
  return {std::move(parsedQuery_)};
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::LoadContext* ctx) {
  AD_CORRECTNESS_CHECK(visibleVariables_.empty());
  GraphPattern pattern{allocator()};
  auto iri = visit(ctx->iri());
  // The `LOAD` Update operation is translated into something like
  // `INSERT { ?s ?p ?o } WHERE { LOAD_OP <iri> [SILENT] }`. Where `LOAD_OP` is
  // an internal operation that binds the result of parsing the given RDF
  // document into the variables `?s`, `?p`, and `?o`.
  pattern._graphPatterns.emplace_back(
      parsedQuery::Load{iri, static_cast<bool>(ctx->SILENT())});
  parsedQuery_._rootGraphPattern = std::move(pattern);
  addVisibleVariable(Variable("?s"));
  addVisibleVariable(Variable("?p"));
  addVisibleVariable(Variable("?o"));
  parsedQuery_.registerVariablesVisibleInQueryBody(visibleVariables_);
  visibleVariables_.clear();
  using Quad = SparqlTripleSimpleWithGraph;
  qlm::vector<Quad> toInsert{
      {Quad{Variable("?s"), Variable("?p"), Variable("?o"),
            ctx->graphRef() ? Quad::Graph(visit(ctx->graphRef()))
                            : Quad::Graph(std::monostate{})}},
      allocator()};
  parsedQuery_._clause = parsedQuery::UpdateClause{
      allocator(),
      GraphUpdate{{std::move(toInsert),
                   LocalVocab{ad_utility::makeUnlimitedAllocator<Id>()}},
                  updateClause::UpdateTriples{allocator()}}};
  return parsedQuery_;
}

// Helper functions for some inner parts of graph management operations.
namespace {
// _____________________________________________________________________________
TripleComponent::Iri transformGraph(const GraphOrDefault& graph) {
  return std::visit(
      ad_utility::OverloadCallOperator{
          [](const ad_utility::triple_component::Iri& iri) { return iri; },
          [](const DEFAULT&) {
            return ad_utility::triple_component::Iri::fromIriref(
                DEFAULT_GRAPH_IRI);
          }},
      graph);
}
}  // namespace

// _____________________________________________________________________________
// Make a `GraphPatternOperation` that matches all triples in the given graph.
GraphPatternOperation Visitor::makeAllTripleGraphPattern(
    TripleComponent::Iri graphIri) const {
  GraphPattern inner{allocator()};
  inner._graphPatterns.emplace_back(BasicGraphPattern{
      {{{{Variable("?s")}, Variable("?p"), {Variable("?o")}}}, allocator()}});
  return {
      parsedQuery::GroupGraphPattern{std::move(inner), std::move(graphIri)}};
}

// _____________________________________________________________________________
// Make a `GraphPatternOperation` that matches all triples in either all graphs,
// or just named graphs, depending on the value of `behaviour`.
GraphPatternOperation Visitor::makeAllTripleGraphPattern(
    Variable graphVariable,
    parsedQuery::GroupGraphPattern::GraphVariableBehaviour behaviour) const {
  GraphPattern inner{allocator()};
  inner._graphPatterns.emplace_back(BasicGraphPattern{
      {{{{Variable("?s")}, Variable("?p"), {Variable("?o")}}}, allocator()}});
  return {parsedQuery::GroupGraphPattern{std::move(inner),
                                         std::move(graphVariable), behaviour}};
}

namespace {
// ____________________________________________________________________________________
// Make a `SparqlTripleSimpleWithGraph` that templates all triples in the graph.
SparqlTripleSimpleWithGraph makeAllTripleTemplate(
    SparqlTripleSimpleWithGraph::Graph graph) {
  return {
      {Variable("?s")}, {Variable("?p")}, {Variable("?o")}, std::move(graph)};
}
}  // namespace

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::ClearContext* ctx) {
  return makeClear(visit(ctx->graphRefAll()));
}

// ____________________________________________________________________________________
ParsedQuery Visitor::makeClear(const GraphRefAll& graph) {
  using GVB = parsedQuery::GroupGraphPattern::GraphVariableBehaviour;
  using P =
      std::pair<GraphPatternOperation, SparqlTripleSimpleWithGraph::Graph>;
  auto [graphPattern, updatePattern] = std::visit(
      ad_utility::OverloadCallOperator{
          [this](const GraphRef& graph) -> P {
            return {makeAllTripleGraphPattern(graph), graph};
          },
          [this](const DEFAULT&) -> P {
            auto defaultGraph = ad_utility::triple_component::Iri::fromIriref(
                DEFAULT_GRAPH_IRI);
            auto copy = defaultGraph;
            return {makeAllTripleGraphPattern(std::move(defaultGraph)),
                    std::move(copy)};
          },
          [this](const NAMED&) -> P {
            return {makeAllTripleGraphPattern(Variable{"?g"}, GVB::NAMED),
                    Variable{"?g"}};
          },
          [this](const ALL&) -> P {
            return {makeAllTripleGraphPattern(Variable{"?g"}, GVB::ALL),
                    Variable{"?g"}};
          }},
      graph);
  parsedQuery_._rootGraphPattern._graphPatterns.push_back(
      std::move(graphPattern));
  parsedQuery_._clause = parsedQuery::UpdateClause{
      allocator(),
      GraphUpdate{
          updateClause::UpdateTriples{allocator()},
          {{{makeAllTripleTemplate(std::move(updatePattern))}, allocator()},
           LocalVocab{ad_utility::makeUnlimitedAllocator<Id>()}}}};
  parsedQuery_.datasetClauses_ = activeDatasetClauses_;
  return parsedQuery_;
}

// ____________________________________________________________________________________
ParsedQuery Visitor::makeAdd(const GraphOrDefault& source,
                             const GraphOrDefault& target) {
  parsedQuery_._rootGraphPattern._graphPatterns.push_back(
      makeAllTripleGraphPattern(transformGraph(source)));
  parsedQuery_._clause = parsedQuery::UpdateClause{
      allocator(),
      GraphUpdate{
          {{{makeAllTripleTemplate(transformGraph(target))}, allocator()},
           LocalVocab{ad_utility::makeUnlimitedAllocator<Id>()}},
          updateClause::UpdateTriples{allocator()}}};
  parsedQuery_.datasetClauses_ = activeDatasetClauses_;
  return parsedQuery_;
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::DropContext* ctx) {
  return makeClear(visit(ctx->graphRefAll()));
}

// ____________________________________________________________________________________
std::vector<ParsedQuery> Visitor::visit(const Parser::CreateContext*) {
  // Create is a no-op because we don't explicitly record the existence of empty
  // graphs.
  return {};
}

// ____________________________________________________________________________________
std::vector<ParsedQuery> Visitor::visit(Parser::AddContext* ctx) {
  AD_CORRECTNESS_CHECK(ctx->graphOrDefault().size() == 2);
  auto from = visit(ctx->graphOrDefault()[0]);
  auto to = visit(ctx->graphOrDefault()[1]);

  if (from == to) {
    return {};
  }

  return {makeAdd(from, to)};
}

// _____________________________________________________________________________
std::vector<ParsedQuery> Visitor::makeCopy(const GraphOrDefault& from,
                                           const GraphOrDefault& to) {
  std::vector<ParsedQuery> updates{makeClear(transformGraph(to))};
  resetStateForMultipleUpdates();
  updates.push_back(makeAdd(from, to));

  return updates;
}

// ____________________________________________________________________________________
std::pair<GraphOrDefault, GraphOrDefault> Visitor::visitFromTo(
    std::vector<Parser::GraphOrDefaultContext*> ctxs) {
  AD_CORRECTNESS_CHECK(ctxs.size() == 2);
  return {visit(ctxs[0]), visit(ctxs[1])};
}

// ____________________________________________________________________________________
std::vector<ParsedQuery> Visitor::visit(Parser::MoveContext* ctx) {
  auto [from, to] = visitFromTo(ctx->graphOrDefault());

  if (from == to) {
    return {};
  }

  std::vector<ParsedQuery> updates = makeCopy(from, to);
  resetStateForMultipleUpdates();
  updates.push_back(makeClear(transformGraph(from)));

  return updates;
}

// ____________________________________________________________________________________
std::vector<ParsedQuery> Visitor::visit(Parser::CopyContext* ctx) {
  auto [from, to] = visitFromTo(ctx->graphOrDefault());

  if (from == to) {
    return {};
  }

  return makeCopy(from, to);
}

// ____________________________________________________________________________________
GraphUpdate Visitor::visit(Parser::InsertDataContext* ctx) {
  BlankNodeAdder bn{blankNodeManager_};
  return {visit(ctx->quadData())
              .toTriplesWithGraph(std::monostate{}, bn, allocator()),
          updateClause::UpdateTriples{allocator()}};
}

// ____________________________________________________________________________________
GraphUpdate Visitor::visit(Parser::DeleteDataContext* ctx) {
  BlankNodeAdder bn{blankNodeManager_};
  auto cleanup = setBlankNodeTreatmentForScope(TreatBlankNodesAs::Illegal);
  auto quads = visit(ctx->quadData());
  return {updateClause::UpdateTriples{allocator()},
          quads.toTriplesWithGraph(std::monostate{}, bn, allocator())};
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::DeleteWhereContext* ctx) {
  AD_CORRECTNESS_CHECK(visibleVariables_.empty());
  parsedQuery_.datasetClauses_ = activeDatasetClauses_;
  GraphPattern pattern{allocator()};
  auto cleanup = setBlankNodeTreatmentForScope(TreatBlankNodesAs::Illegal);
  auto triples = visit(ctx->quadPattern());
  pattern._graphPatterns = triples.toGraphPatternOperations(allocator());
  parsedQuery_._rootGraphPattern = std::move(pattern);
  // The query body and template are identical. No need to check that variables
  // are visible. But they need to be registered.
  triples.forAllVariables([this](const Variable& v) { addVisibleVariable(v); });
  parsedQuery_.registerVariablesVisibleInQueryBody(visibleVariables_);
  visibleVariables_.clear();
  BlankNodeAdder bn{blankNodeManager_};
  parsedQuery_._clause = parsedQuery::UpdateClause{
      allocator(), GraphUpdate{updateClause::UpdateTriples{allocator()},
                               triples.toTriplesWithGraph(std::monostate{}, bn,
                                                          allocator())}};
  return parsedQuery_;
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::ModifyContext* ctx) {
  auto ensureVariableIsVisible = [&ctx, this](const Variable& v) {
    if (!ad_utility::contains(parsedQuery_.getVisibleVariables(), v)) {
      reportError(ctx, absl::StrCat("Variable ", v.name(),
                                    " was not bound in the query body."));
    }
  };
  auto visitTemplateClause = [&ensureVariableIsVisible, this](
                                 auto* ctx, auto* target,
                                 const auto& defaultGraph) {
    if (ctx) {
      auto quads = this->visit(ctx);
      quads.forAllVariables(ensureVariableIsVisible);
      BlankNodeAdder bn{blankNodeManager_};
      *target = quads.toTriplesWithGraph(defaultGraph, bn, allocator());
    }
  };

  // The graph specified in the `WITH` clause or `std::monostate{}` if there was
  // no with clause.
  auto withGraph = [&ctx, this]() -> SparqlTripleSimpleWithGraph::Graph {
    std::optional<Iri> with;
    if (ctx->iri() && datasetsAreFixed_) {
      reportError(ctx->iri(),
                  "`WITH` is disallowed in section 2.2.3 of the SPARQL "
                  "1.1 protocol standard if the `using-graph-uri` or "
                  "`using-named-graph-uri` http parameters are used");
    }
    visitIf(&with, ctx->iri());
    if (with.has_value()) {
      return std::move(with.value());
    }
    return std::monostate{};
  }();

  AD_CORRECTNESS_CHECK(visibleVariables_.empty());
  parsedQuery_.datasetClauses_ =
      setAndGetDatasetClauses(visitVector(ctx->usingClause()));

  // If there is no USING clause, but a WITH clause, then the graph specified in
  // the WITH clause is used as the default graph in the WHERE clause of this
  // update.
  if (const auto* withGraphIri = std::get_if<Iri>(&withGraph);
      parsedQuery_.datasetClauses_.isUnconstrainedOrWithClause() &&
      withGraphIri != nullptr) {
    parsedQuery_.datasetClauses_ =
        parsedQuery::DatasetClauses::fromWithClause(*withGraphIri);
  }

  auto graphPattern = visit(ctx->groupGraphPattern());
  parsedQuery_._rootGraphPattern = std::move(graphPattern);
  parsedQuery_.registerVariablesVisibleInQueryBody(visibleVariables_);
  visibleVariables_.clear();
  auto op = GraphUpdate{allocator()};

  // If there was a `WITH` clause, then the specified graph is used for all
  // triples inside the INSERT/DELETE templates that are outside explicit `GRAPH
  // {}` clauses.
  auto cleanup = setBlankNodeTreatmentForScope(TreatBlankNodesAs::BlankNodes);
  visitTemplateClause(ctx->insertClause(), &op.toInsert_, withGraph);
  // We use an explicit scope s.t. the restoration of the original
  // blank node treatment via the `cleanup`s works correctly.
  {
    auto innerCleanup =
        setBlankNodeTreatmentForScope(TreatBlankNodesAs::Illegal);
    visitTemplateClause(ctx->deleteClause(), &op.toDelete_, withGraph);
  }
  parsedQuery_._clause = parsedQuery::UpdateClause{allocator(), op};

  return parsedQuery_;
}

// ____________________________________________________________________________________
Quads Visitor::visit(Parser::DeleteClauseContext* ctx) {
  return visit(ctx->quadPattern());
}

// ____________________________________________________________________________________
Quads Visitor::visit(Parser::InsertClauseContext* ctx) {
  return visit(ctx->quadPattern());
}

// ____________________________________________________________________________________
GraphOrDefault Visitor::visit(Parser::GraphOrDefaultContext* ctx) {
  if (ctx->iri()) {
    return visit(ctx->iri());
  } else {
    return DEFAULT{};
  }
}

// ____________________________________________________________________________________
GraphRef Visitor::visit(Parser::GraphRefContext* ctx) {
  return visit(ctx->iri());
}

// ____________________________________________________________________________________
GraphRefAll Visitor::visit(Parser::GraphRefAllContext* ctx) {
  if (ctx->graphRef()) {
    return visit(ctx->graphRef());
  } else if (ctx->DEFAULT()) {
    return DEFAULT{};
  } else if (ctx->NAMED()) {
    return NAMED{};
  } else if (ctx->ALL()) {
    return ALL{};
  } else {
    AD_FAIL();
  }
}

// ____________________________________________________________________________________
Quads Visitor::visit(Parser::QuadPatternContext* ctx) {
  return visit(ctx->quads());
}

// ____________________________________________________________________________________
Quads Visitor::visit(Parser::QuadDataContext* ctx) {
  // Inside the `QuadData` rule, blank nodes are treated as blank nodes,
  // not as variables.
  auto cleanup = setBlankNodeTreatmentForScope(TreatBlankNodesAs::BlankNodes);
  auto quads = visit(ctx->quads());
  quads.forAllVariables([&ctx](const Variable& v) {
    reportError(ctx->quads(),
                "Variables (" + v.name() + ") are not allowed here.");
  });
  return quads;
}

// ____________________________________________________________________________________
Quads Visitor::visit(Parser::QuadsContext* ctx) {
  // The ordering of the individual triplesTemplate and quadsNotTriples is not
  // relevant and also not known.
  Quads quads;
  quads.freeTriples_ = ad_utility::flatten(visitVector(ctx->triplesTemplate()));
  for (auto& [graph, triples] : visitVector(ctx->quadsNotTriples())) {
    quads.graphTriples_.emplace_back(std::move(graph), std::move(triples));
  }
  return quads;
}

// ____________________________________________________________________________________
Quads::GraphBlock Visitor::visit(Parser::QuadsNotTriplesContext* ctx) {
  auto graph = visit(ctx->varOrIri());
  // Short circuit when the triples section is empty
  if (!ctx->triplesTemplate()) {
    return {graph, {}};
  }

  return {graph, visit(ctx->triplesTemplate())};
}

// _____________________________________________________________________________
void Visitor::selectExistsVariables(SparqlFilter& filter) const {
  for (SparqlExpression* sparqlExpression :
       filter.expression_.getExistsExpressions()) {
    auto* existsExpression = dynamic_cast<ExistsExpression*>(sparqlExpression);
    AD_CORRECTNESS_CHECK(existsExpression);
    existsExpression->selectVariables(visibleVariables_);
  }
}

// _____________________________________________________________________________
GraphPattern Visitor::visit(Parser::GroupGraphPatternContext* ctx) {
  GraphPattern pattern{allocator()};

  // The triples inside a group belong to a basic graph pattern of their own,
  // no matter which basic graph pattern was active in the enclosing scope.
  blankNodeLabelsInCurrentBasicGraphPattern_.clear();

  // The following code makes sure that the variables from outside the graph
  // pattern are NOT visible inside the graph pattern, but the variables from
  // the graph pattern are visible outside the graph pattern.
  auto visibleVariablesSoFar = std::move(visibleVariables_);
  visibleVariables_.clear();
  auto mergeVariables =
      ad_utility::makeOnDestructionDontThrowDuringStackUnwinding(
          [this, &visibleVariablesSoFar]() {
            std::swap(visibleVariables_, visibleVariablesSoFar);
            visibleVariables_.insert(visibleVariables_.end(),
                                     visibleVariablesSoFar.begin(),
                                     visibleVariablesSoFar.end());
          });
  if (ctx->subSelect()) {
    auto parsedQuerySoFar =
        std::exchange(parsedQuery_, ParsedQuery{allocator()});
    pattern._graphPatterns.emplace_back(visit(ctx->subSelect()));
    parsedQuery_ = std::move(parsedQuerySoFar);
    return pattern;
  }
  AD_CORRECTNESS_CHECK(ctx->groupGraphPatternSub());
  // If the body of the group is exactly one `INCLUDE`, the group becomes a
  // copy of the pattern of the corresponding named subquery.
  if (auto* includeCtx = getSoleIncludeClause(ctx->groupGraphPatternSub())) {
    return visitSoleInclude(includeCtx, ctx);
  }
  auto [subOps, filters] = visit(ctx->groupGraphPatternSub());
  pattern._graphPatterns = std::move(subOps);
  for (auto& filter : filters) {
    selectExistsVariables(filter);
    if (auto langFilterData = filter.expression_.getLanguageFilterExpression();
        langFilterData.has_value()) {
      const auto& [variable, language] = langFilterData.value();
      if (pattern.addLanguageFilter(variable, language)) {
        continue;
      }
    }
    pattern._filters.push_back(std::move(filter));
  }
  return pattern;
}

Visitor::OperationsAndFilters Visitor::visit(
    Parser::GroupGraphPatternSubContext* ctx) {
  qlm::vector<GraphPatternOperation> ops{allocator()};
  qlm::vector<SparqlFilter> filters{allocator()};
  auto outerGeoFunctionArgVariables =
      std::exchange(geoFunctionArgVariables_, {});

  auto filter = [&filters](SparqlFilter filter) {
    filters.emplace_back(std::move(filter));
  };
  auto op = [&ops](GraphPatternOperation op) {
    ops.emplace_back(std::move(op));
  };

  if (ctx->triplesBlock()) {
    ops.emplace_back(visit(ctx->triplesBlock()));
  }
  for (auto& [graphPattern, triples] :
       visitVector(ctx->graphPatternNotTriplesAndMaybeTriples())) {
    std::visit(ad_utility::OverloadCallOperator{filter, op},
               std::move(graphPattern));

    // TODO<C++23>: use `optional.transform` for this pattern.
    if (!triples.has_value()) {
      continue;
    }
    if (ops.empty() || !std::holds_alternative<BasicGraphPattern>(ops.back())) {
      ops.emplace_back(BasicGraphPattern{{{}, allocator()}});
    }
    std::get<BasicGraphPattern>(ops.back())
        .appendTriples(std::move(triples.value()));
  }
  checkWktInValues(ops, ctx);
  geoFunctionArgVariables_ = std::move(outerGeoFunctionArgVariables);
  return {std::move(ops), std::move(filters)};
}

Visitor::OperationOrFilterAndMaybeTriples Visitor::visit(
    Parser::GraphPatternNotTriplesAndMaybeTriplesContext* ctx) {
  auto operationOrFilter = visit(ctx->graphPatternNotTriples());
  // A `FILTER` is part of the surrounding basic graph pattern, everything else
  // (`OPTIONAL`, `GRAPH`, `UNION`, `BIND`, ...) ends it, so the triples that
  // follow belong to a new basic graph pattern.
  if (!std::holds_alternative<SparqlFilter>(operationOrFilter)) {
    blankNodeLabelsInCurrentBasicGraphPattern_.clear();
  }
  return {std::move(operationOrFilter), visitOptional(ctx->triplesBlock())};
}

// ____________________________________________________________________________________
BasicGraphPattern Visitor::visit(Parser::TriplesBlockContext* ctx) {
  auto registerIfVariable = [this](const auto& variant) {
    if (std::holds_alternative<Variable>(variant)) {
      addVisibleVariable(std::get<Variable>(variant));
    }
  };
  auto convertAndRegisterTriple =
      [&registerIfVariable,
       this](const TripleWithPropertyPath& triple) -> SparqlTriple {
    registerIfVariable(triple.subject_);
    registerIfVariable(triple.predicate_);
    registerIfVariable(triple.object_);

    return {graphTermToTripleComponentWithEncoding(triple.subject_),
            triple.predicate_,
            graphTermToTripleComponentWithEncoding(triple.object_)};
  };

  BasicGraphPattern triples = {
      ad_utility::transform(visit(ctx->triplesSameSubjectPath()),
                            convertAndRegisterTriple, allocator())};
  if (ctx->triplesBlock()) {
    triples.appendTriples(visit(ctx->triplesBlock()));
  }
  return triples;
}

// ____________________________________________________________________________________
Visitor::OperationOrFilter Visitor::visit(
    Parser::GraphPatternNotTriplesContext* ctx) {
  return visitAlternative<std::variant<GraphPatternOperation, SparqlFilter>>(
      ctx->filterR(), ctx->optionalGraphPattern(), ctx->minusGraphPattern(),
      ctx->bind(), ctx->inlineData(), ctx->groupOrUnionGraphPattern(),
      ctx->graphGraphPattern(), ctx->serviceGraphPattern(),
      ctx->includeClause());
}

// ____________________________________________________________________________________
GraphPatternOperation Visitor::visit(Parser::OptionalGraphPatternContext* ctx) {
  auto pattern = visit(ctx->groupGraphPattern());
  return GraphPatternOperation{parsedQuery::Optional{std::move(pattern)}};
}

// _____________________________________________________________________________
CPP_variadic_template_def(typename T, typename... Args)(
    requires std::is_constructible_v<T, Args...>)
parsedQuery::GraphPatternOperation Visitor::visitMagicServiceQuery(
    Parser::ServiceGraphPatternContext* ctx, Args&&... args) {
  T target{AD_FWD(args)...};
  auto parseGraphPattern =
      [&target](const parsedQuery::GraphPatternOperation& op) {
        if (std::holds_alternative<parsedQuery::BasicGraphPattern>(op)) {
          target.addBasicPattern(std::get<parsedQuery::BasicGraphPattern>(op));
        } else if (std::holds_alternative<parsedQuery::GroupGraphPattern>(op)) {
          target.addGraph(op);
        } else {
          throw std::runtime_error{absl::StrCat(
              "Unsupported element in a magic service query of type `",
              target.name(),
              "`. Only triples and `{ group graph patterns }` are allowed ")};
        }
      };

  parsedQuery::GraphPattern graphPattern = visit(ctx->groupGraphPattern());
  try {
    for (const auto& op : graphPattern._graphPatterns) {
      parseGraphPattern(op);
    }
  } catch (const std::exception& e) {
    // Annotate the occurring exceptions with the correct position inside the
    // query.
    reportError(ctx->groupGraphPattern(), e.what());
  }

  // Check that the configuration is valid and report an error otherwise.
  try {
    target.validate();
  } catch (const std::exception& ex) {
    reportError(ctx, ex.what());
  }

  return target;
}

// Parsing for the `serviceGraphPattern` rule.
GraphPatternOperation Visitor::visit(Parser::ServiceGraphPatternContext* ctx) {
  // Get the IRI and if a variable is specified, report that we do not support
  // it yet.
  //
  // NOTE: According to the grammar, this should either be a `Variable` or an
  // `Iri`, but due to (not very good) technical reasons, the `visit` returns a
  // `std::variant<Variable, GraphTerm>`, where `GraphTerm` is a
  // `std::variant<Literal, BlankNode, Iri>`, hence the `AD_CONTRACT_CHECK`.
  //
  // TODO: Also support variables. The semantics is to make a connection for
  // each IRI matching the variable and take the union of the results.
  VarOrIri varOrIri = visit(ctx->varOrIri());
  auto serviceIri =
      std::visit(ad_utility::OverloadCallOperator{
                     [&ctx](const Variable&) -> Iri {
                       reportNotSupported(ctx->varOrIri(),
                                          "Variable endpoint in SERVICE is");
                     },
                     [](const Iri& iri) -> Iri { return iri; }},
                 varOrIri);

  if (serviceIri.toStringRepresentation() == PATH_SEARCH_IRI) {
    return visitMagicServiceQuery<parsedQuery::PathQuery>(ctx);
  } else if (serviceIri.toStringRepresentation() == SPATIAL_SEARCH_IRI) {
    return visitMagicServiceQuery<parsedQuery::SpatialQuery>(ctx);
  } else if (serviceIri.toStringRepresentation() == TEXT_SEARCH_IRI) {
    return visitMagicServiceQuery<parsedQuery::TextSearchQuery>(ctx);
  } else if (serviceIri.toStringRepresentation() == ROW_NUMBER_IRI) {
    return visitMagicServiceQuery<parsedQuery::RowNumberQuery>(ctx);
  } else if (serviceIri.toStringRepresentation() == EXTERNAL_VALUES_IRI ||
             ql::starts_with(serviceIri.toStringRepresentation(),
                             EXTERNAL_VALUES_IRI_PREFIX)) {
    return visitMagicServiceQuery<parsedQuery::ExternalValuesQuery>(ctx,
                                                                    serviceIri);
  } else if (ql::starts_with(serviceIri.getContent(),
                             CACHED_RESULT_WITH_NAME_PREFIX)) {
    return visitMagicServiceQuery<parsedQuery::NamedCachedResult>(ctx,
                                                                  serviceIri);
  } else if (ql::starts_with(serviceIri.getContent(),
                             MATERIALIZED_VIEW_IRI_WITHOUT_BRACKETS)) {
    return visitMagicServiceQuery<parsedQuery::MaterializedViewQuery>(
        ctx, serviceIri);
  }
  // Parse the body of the SERVICE query. Add the visible variables from the
  // SERVICE clause to the visible variables so far, but also remember them
  // separately (with duplicates removed) because we need them in `Service.cpp`
  // when computing the result for this operation.
  qlm::vector<Variable> visibleVariablesSoFar = std::move(visibleVariables_);
  // Remember that we are inside a remote `SERVICE` while parsing the body (an
  // `INCLUDE` is rejected there), and restore the previous state afterwards.
  bool wasInsideRemoteService = std::exchange(isInsideRemoteService_, true);
  absl::Cleanup restoreIsInsideRemoteService{[this, wasInsideRemoteService]() {
    isInsideRemoteService_ = wasInsideRemoteService;
  }};
  parsedQuery::GraphPattern graphPattern = visit(ctx->groupGraphPattern());
  // Note: The `visit` call in the line above has filled the `visibleVariables_`
  // member with all the variables visible inside the graph pattern.
  std::vector<Variable> visibleVariablesServiceQuery =
      ad_utility::removeDuplicates(visibleVariables_);
  visibleVariables_ = std::move(visibleVariablesSoFar);
  visibleVariables_.insert(visibleVariables_.end(),
                           visibleVariablesServiceQuery.begin(),
                           visibleVariablesServiceQuery.end());
  // Create suitable `parsedQuery::Service` object and return it.
  return parsedQuery::Service{
      std::move(visibleVariablesServiceQuery), std::move(serviceIri),
      prologueString_, getOriginalInputForContext(ctx->groupGraphPattern()),
      static_cast<bool>(ctx->SILENT())};
}

// ____________________________________________________________________________
parsedQuery::GraphPatternOperation Visitor::visit(
    Parser::GraphGraphPatternContext* ctx) {
  auto varOrIri = visit(ctx->varOrIri());
  auto group = visit(ctx->groupGraphPattern());
  return std::visit(
      ad_utility::OverloadCallOperator{
          [this, &group](const Variable& graphVar) {
            addVisibleVariable(graphVar);
            bool includeDefaultGraph = getRuntimeParameter<
                &RuntimeParameters::treatDefaultGraphAsNamedGraph_>();
            using GVB = parsedQuery::GroupGraphPattern::GraphVariableBehaviour;
            return parsedQuery::GroupGraphPattern{
                std::move(group), graphVar,
                includeDefaultGraph ? GVB::ALL : GVB::NAMED};
          },
          [&group](const TripleComponent::Iri& graphIri) {
            return parsedQuery::GroupGraphPattern{std::move(group), graphIri};
          }},
      varOrIri);
}

// Parsing for the `expression` rule.
sparqlExpression::SparqlExpression::Ptr Visitor::visit(
    Parser::ExpressionContext* ctx) {
  return visit(ctx->conditionalOrExpression());
}

// Parsing for the `whereClause` rule.
Visitor::PatternAndVisibleVariables Visitor::visit(
    Parser::WhereClauseContext* ctx) {
  // Get the variables visible in this WHERE clause separately from the visible
  // variables so far because they might not all be visible in the outer query.
  // Adding appropriately to the visible variables so far is then taken care of
  // in `visit(SubSelectContext*)`.
  qlm::vector<Variable> visibleVariablesSoFar = std::move(visibleVariables_);
  auto graphPatternWhereClause = visit(ctx->groupGraphPattern());
  // Using `std::exchange` as per Johannes' suggestion. I am slightly irritated
  // that this calls the move constructor AND the move assignment operator for
  // the second argument, since this is a potential performance issue (not in
  // this case though).
  auto visibleVariablesWhereClause =
      std::exchange(visibleVariables_, std::move(visibleVariablesSoFar));
  return {std::move(graphPatternWhereClause),
          std::move(visibleVariablesWhereClause)};
}

// ____________________________________________________________________________________
SolutionModifiers Visitor::visit(Parser::SolutionModifierContext* ctx) {
  SolutionModifiers modifiers{
      qlm::vector<GroupKey>{allocator()},
      qlm::vector<SparqlFilter>{allocator()},
      OrderClause{IsInternalSort::False, qlm::vector<OrderKey>{allocator()}}};
  visitIf(&modifiers.groupByVariables_, ctx->groupClause());
  visitIf(&modifiers.havingClauses_, ctx->havingClause());
  visitIf(&modifiers.orderBy_, ctx->orderClause());
  visitIf(&modifiers.limitOffset_, ctx->limitOffsetClauses());
  return modifiers;
}

// ____________________________________________________________________________________
LimitOffsetClause Visitor::visit(Parser::LimitOffsetClausesContext* ctx) {
  LimitOffsetClause clause{};
  visitIf(&clause._limit, ctx->limitClause());
  visitIf(&clause._offset, ctx->offsetClause());
  visitIf(&clause.textLimit_, ctx->textLimitClause());
  return clause;
}

// ____________________________________________________________________________________
qlm::vector<SparqlFilter> Visitor::visit(Parser::HavingClauseContext* ctx) {
  return visitQlmVector(ctx->havingCondition());
}

// ____________________________________________________________________________________
SparqlFilter Visitor::visit(Parser::HavingConditionContext* ctx) {
  return {visitExpressionPimpl(ctx->constraint())};
}

// ____________________________________________________________________________________
OrderClause Visitor::visit(Parser::OrderClauseContext* ctx) {
  auto orderKeys = visitQlmVector(ctx->orderCondition());

  if (ctx->internalSortBy) {
    auto isDescending = [](const auto& variant) {
      return std::visit([](const auto& k) { return k.isDescending_; }, variant);
    };
    if (ql::ranges::any_of(orderKeys, isDescending)) {
      reportError(ctx,
                  "When using the `INTERNAL SORT BY` modifier, all sorted "
                  "variables have to be ascending");
    }
    return {IsInternalSort::True, std::move(orderKeys)};
  } else {
    AD_CONTRACT_CHECK(ctx->orderBy);
    return {IsInternalSort::False, std::move(orderKeys)};
  }
}

// ____________________________________________________________________________________
qlm::vector<GroupKey> Visitor::visit(Parser::GroupClauseContext* ctx) {
  return visitQlmVector(ctx->groupCondition());
}

// ____________________________________________________________________________________
std::optional<parsedQuery::ConstructClause> Visitor::visit(
    Parser::ConstructTemplateContext* ctx) {
  if (ctx->constructTriples()) {
    auto cleanup = setBlankNodeTreatmentForScope(TreatBlankNodesAs::BlankNodes);
    return parsedQuery::ConstructClause{allocator(),
                                        visit(ctx->constructTriples())};
  } else {
    return std::nullopt;
  }
}

// ____________________________________________________________________________________
std::string Visitor::visit(Parser::StringContext* ctx) {
  return RdfEscaping::normalizeRDFLiteral(ctx->getText());
}

// ____________________________________________________________________________________
TripleComponent::Iri Visitor::visit(Parser::IriContext* ctx) {
  auto iri = visitAlternative<std::string>(ctx->iriref(), ctx->prefixedName());
  if (!ctx->PREFIX_LANGTAG()) {
    return TripleComponent::Iri::fromIriref(std::move(iri));
  }
  // The text of a `PREFIX_LANGTAG` is the language tag enclosed in `@`, e.g.
  // `@en@`; strip those to obtain the bare language tag.
  std::string prefixLangtag = ctx->PREFIX_LANGTAG()->getText();
  AD_CORRECTNESS_CHECK(prefixLangtag.size() > 2);
  return TripleComponent::Iri::fromLangtagAndIriref(
      std::string_view{prefixLangtag}.substr(1, prefixLangtag.size() - 2), iri);
}

// ____________________________________________________________________________________
std::string Visitor::visit(Parser::IrirefContext* ctx) const {
  if (!baseIri_.has_value()) {
    return ctx->getText();
  }
  return ad_utility::triple_component::Iri::fromIrirefConsiderBase(
             ctx->getText(), baseIri_.value())
      .toStringRepresentation();
}

// ____________________________________________________________________________________
std::string Visitor::visit(Parser::PrefixedNameContext* ctx) {
  return visitAlternative<std::string>(ctx->pnameLn(), ctx->pnameNs());
}

// ____________________________________________________________________________________
std::string Visitor::visit(Parser::PnameLnContext* ctx) {
  std::string text = ctx->getText();
  auto pos = text.find(':');
  auto pnameNS = text.substr(0, pos);
  auto pnLocal = text.substr(pos + 1);
  if (!prefixMap_.contains(pnameNS)) {
    // TODO<joka921> : proper name
    reportError(ctx, "Prefix " + pnameNS +
                         " was not registered using a PREFIX declaration");
  }
  auto inner = prefixMap_[pnameNS];
  // strip the trailing ">"
  inner = inner.substr(0, inner.size() - 1);
  return inner + RdfEscaping::unescapePrefixedIri(pnLocal) + ">";
}

// ____________________________________________________________________________________
std::string Visitor::visit(Parser::PnameNsContext* ctx) {
  auto text = ctx->getText();
  auto prefix = text.substr(0, text.length() - 1);
  if (!prefixMap_.contains(prefix)) {
    // TODO<joka921> : proper name
    reportError(ctx, "Prefix " + prefix +
                         " was not registered using a PREFIX declaration");
  }
  return prefixMap_[prefix];
}

// ____________________________________________________________________________________
DatasetClause SparqlQleverVisitor::visit(Parser::UsingClauseContext* ctx) {
  if (datasetsAreFixed_) {
    reportError(ctx,
                "`USING [NAMED]` is disallowed in section 2.2.3 of the SPARQL "
                "1.1 protocol standard if the `using-graph-uri` or "
                "`using-named-graph-uri` http parameters are used");
  }
  if (ctx->NAMED()) {
    return {visit(ctx->iri()), true};
  } else {
    return {visit(ctx->iri()), false};
  }
}

// ____________________________________________________________________________________
void Visitor::visit(Parser::PrologueContext* ctx) {
  // Process in an interleaved way, so PREFIX statements are processed correctly
  // to only use the BASE IRIs defined before them, not after them.
  for (auto* child : ctx->children) {
    if (auto* baseDecl = dynamic_cast<Parser::BaseDeclContext*>(child)) {
      visit(baseDecl);
    } else {
      auto* prefixDecl = dynamic_cast<Parser::PrefixDeclContext*>(child);
      AD_CORRECTNESS_CHECK(prefixDecl != nullptr);
      visit(prefixDecl);
    }
  }
  // Remember the whole prologue (we need this when we encounter a SERVICE
  // clause, see `visit(ServiceGraphPatternContext*)` below.
  if (ctx->getStart() && ctx->getStop()) {
    prologueString_ = getOriginalInputForContext(ctx);
  }
}

// ____________________________________________________________________________________
void Visitor::visit(Parser::BaseDeclContext* ctx) {
  auto rawIri = ctx->iriref()->getText();
  bool hasScheme = ctre::starts_with<iriSchemeRegex>(rawIri);
  if (!hasScheme) {
    reportError(
        ctx,
        "The base IRI must be an absolute IRI with a scheme, was: " + rawIri);
  }
  auto iri =
      TripleComponent::Iri::fromStringRepresentation(visit(ctx->iriref()));
  baseIri_ = qlever::util::ParsedIri{iri.getContent()};
}

// ____________________________________________________________________________________
void Visitor::visit(Parser::PrefixDeclContext* ctx) {
  auto text = ctx->PNAME_NS()->getText();
  // Remove the ':' at the end of the PNAME_NS
  auto prefixLabel = text.substr(0, text.length() - 1);
  auto prefixIri = visit(ctx->iriref());
  prefixMap_[prefixLabel] = prefixIri;
}

// ____________________________________________________________________________________
ParsedQuery Visitor::visit(Parser::SelectQueryContext* ctx) {
  parsedQuery_._clause = visit(ctx->selectClause());
  parsedQuery_.datasetClauses_ =
      setAndGetDatasetClauses(visitVector(ctx->datasetClause()));
  visitWhereClause(ctx->whereClause(), parsedQuery_);
  parsedQuery_.addSolutionModifiers(
      visit(ctx->solutionModifier()), makeInternalVariableGenerator(),
      std::exchange(postQueryValues_, std::nullopt));
  return parsedQuery_;
}

// ____________________________________________________________________________________
template <typename Ctx>
auto Visitor::visitInFreshQueryContext(Ctx* ctx)
    -> FreshQueryContextResult<
        decltype(std::declval<SparqlQleverVisitor&>().visit(ctx))> {
  auto queryBackup = std::exchange(parsedQuery_, ParsedQuery{allocator()});
  auto variablesBackup = std::move(visibleVariables_);
  visibleVariables_.clear();
  // The visited group starts a basic graph pattern of its own, but the basic
  // graph pattern of the outer query continues afterwards (an `EXISTS` is part
  // of a `FILTER`, which does not end it), so its blank node labels must be
  // restored as well.
  auto blankNodeLabelsBackup =
      std::exchange(blankNodeLabelsInCurrentBasicGraphPattern_, {});
  // The restoring assignments are moves and cannot throw, so the cleanup
  // is safe also during stack unwinding.
  static_assert(std::is_nothrow_move_assignable_v<ParsedQuery>);
  static_assert(std::is_nothrow_move_assignable_v<qlm::vector<Variable>>);
  static_assert(std::is_nothrow_move_assignable_v<
                decltype(blankNodeLabelsInCurrentBasicGraphPattern_)>);
  absl::Cleanup restoreBackups{
      [this, &queryBackup, &variablesBackup, &blankNodeLabelsBackup]() {
        parsedQuery_ = std::move(queryBackup);
        visibleVariables_ = std::move(variablesBackup);
        blankNodeLabelsInCurrentBasicGraphPattern_ =
            std::move(blankNodeLabelsBackup);
      }};
  auto result = visit(ctx);
  // NOTE: The following moves happen before `restoreBackups` runs, which then
  // assigns the backups over the moved-from members.
  return {std::move(result), std::move(parsedQuery_),
          std::move(visibleVariables_)};
}

// ____________________________________________________________________________________
void Visitor::visit(Parser::NamedSubqueryDefinitionContext* ctx) {
  auto name = ctx->NAMED_SUBQUERY_NAME()->getText();
  // The second alternative of the grammar rule matches Blazegraph's syntax
  // for named subqueries, where the name comes after the body. It exists only
  // so that we can report the following informative error for it.
  if (ctx->NAMED_SUBQUERY_NAME()->getSymbol()->getTokenIndex() >
      ctx->AS()->getSymbol()->getTokenIndex()) {
    reportError(
        ctx,
        absl::StrCat("QLever expects the name of a named subquery before its "
                     "body, that is, `WITH ",
                     name, " AS { ... }`. The reverse order `WITH { ... } AS ",
                     name, "`, as used by Blazegraph, is not supported"));
  }
  // The pattern of a named subquery is parsed in a clean environment: it sees
  // no variables from the outside, and its variables only become visible via
  // the SELECT clause of the subquery around an `INCLUDE`.
  auto freshContextResult = visitInFreshQueryContext(ctx->groupGraphPattern());
  auto [it, isNewName] = namedSubqueries_.emplace(
      std::move(name),
      NamedSubquery{std::move(freshContextResult.result_),
                    std::move(freshContextResult.visibleVariables_)});
  if (!isNewName) {
    reportError(ctx, absl::StrCat("The named subquery \"", it->first,
                                  "\" is defined more than once"));
  }
}

// ____________________________________________________________________________________
GraphPatternOperation Visitor::visit(Parser::IncludeClauseContext* ctx) {
  // A valid `INCLUDE` (as the entire body of a subquery) is expanded in
  // `visit(GroupGraphPatternContext*)` and never reaches this function.
  reportError(
      ctx, absl::StrCat(
               "An INCLUDE must be the entire body of a subquery, whose SELECT "
               "clause lists the variables of the named subquery that become "
               "visible, for example `{ SELECT ?x (?y AS ?z) WHERE { INCLUDE ",
               ctx->NAMED_SUBQUERY_NAME()->getText(), " } }`"));
}

// ____________________________________________________________________________________
Parser::IncludeClauseContext* Visitor::getSoleIncludeClause(
    Parser::GroupGraphPatternSubContext* ctx) {
  const auto& operations = ctx->graphPatternNotTriplesAndMaybeTriples();
  if (ctx->triplesBlock() != nullptr || operations.size() != 1 ||
      operations[0]->triplesBlock() != nullptr) {
    return nullptr;
  }
  return operations[0]->graphPatternNotTriples()->includeClause();
}

// ____________________________________________________________________________________
ParsedQuery::GraphPattern Visitor::visitSoleInclude(
    Parser::IncludeClauseContext* includeCtx,
    Parser::GroupGraphPatternContext* ctx) {
  const auto name = includeCtx->NAMED_SUBQUERY_NAME()->getText();
  // The body of a remote `SERVICE` is sent to the remote endpoint as the
  // original query text, where the definition of the named subquery does not
  // exist. (The body of a magic `SERVICE` is evaluated by QLever itself.)
  if (isInsideRemoteService_) {
    reportError(includeCtx,
                absl::StrCat("`INCLUDE ", name,
                             "` is not supported inside SERVICE, because the "
                             "body of a SERVICE is evaluated by the remote "
                             "endpoint, which does not know the named "
                             "subquery"));
  }
  // The group must be the body of a subquery. The `visit` call reports the
  // error for a misplaced `INCLUDE` and does not return.
  auto* whereClause = dynamic_cast<Parser::WhereClauseContext*>(ctx->parent);
  auto* subSelect =
      whereClause == nullptr
          ? nullptr
          : dynamic_cast<Parser::SubSelectContext*>(whereClause->parent);
  if (subSelect == nullptr) {
    visit(includeCtx);
  }
  // The subquery must make explicit which variables of the pattern it uses.
  if (subSelect->selectClause()->asterisk != nullptr) {
    reportError(
        includeCtx,
        absl::StrCat("The subquery around `INCLUDE ", name,
                     "` must list the variables that become visible, `SELECT "
                     "*` is not allowed here"));
  }
  auto it = namedSubqueries_.find(name);
  if (it == namedSubqueries_.end()) {
    reportError(
        includeCtx,
        absl::StrCat("The named subquery \"", name,
                     "\" is not defined. Named subqueries must be defined "
                     "before the query body via `WITH ",
                     name, " AS { ... }`"));
  }
  const auto& [pattern, visibleVariables] = it->second;
  ql::ranges::for_each(visibleVariables, [this](const Variable& variable) {
    addVisibleVariable(variable);
  });
  // Deliberately copy the stored pattern, it can be included multiple times.
  return pattern;
}

// ____________________________________________________________________________________
parsedQuery::Subquery Visitor::visit(Parser::SubSelectContext* ctx) {
  ParsedQuery& query = parsedQuery_;
  query._clause = visit(ctx->selectClause());
  visitWhereClause(ctx->whereClause(), query);
  // The trailing `VALUES` clause belongs to the subquery, it is joined before
  // the subquery's `ORDER BY`, `DISTINCT`, projection, and `LIMIT`/`OFFSET`
  // (SPARQL 1.1, sec. 18.2.4.3). Its variables are thus also selected by
  // `SELECT *`.
  query.addSolutionModifiers(visit(ctx->solutionModifier()),
                             makeInternalVariableGenerator(),
                             visit(ctx->valuesClause()));
  // Variables that are selected in this query are visible in the parent query.
  for (const auto& variable : query.selectClause().getSelectedVariables()) {
    addVisibleVariable(variable);
  }
  return parsedQuery::Subquery{std::move(query)};
}

// ____________________________________________________________________________________
GroupKey Visitor::visit(Parser::GroupConditionContext* ctx) {
  if (ctx->var() && !ctx->expression()) {
    return Variable{ctx->var()->getText()};
  }
  // `builtInCall` and `functionCall` are both also an `Expression`.
  auto expr = ctx->builtInCall()    ? visitExpressionPimpl(ctx->builtInCall())
              : ctx->functionCall() ? visitExpressionPimpl(ctx->functionCall())
                                    : visitExpressionPimpl(ctx->expression());
  throwIfContainsAggregate(ctx, expr, "GROUP BY");
  if (ctx->AS() && ctx->var()) {
    return Alias{std::move(expr), visit(ctx->var())};
  } else {
    return expr;
  }
}

// ____________________________________________________________________________________
OrderKey Visitor::visit(Parser::OrderConditionContext* ctx) {
  auto visitExprOrderKey = [this](bool isDescending,
                                  auto* context) -> OrderKey {
    auto expr = visitExpressionPimpl(context);
    if (auto exprIsVariable = expr.getVariableOrNullopt();
        exprIsVariable.has_value()) {
      return VariableOrderKey{exprIsVariable.value(), isDescending};
    } else {
      return ExpressionOrderKey{std::move(expr), isDescending};
    }
  };

  if (ctx->var()) {
    return VariableOrderKey(visit(ctx->var()));
  } else if (ctx->constraint()) {
    return visitExprOrderKey(false, ctx->constraint());
  } else {
    AD_CORRECTNESS_CHECK(ctx->brackettedExpression());
    return visitExprOrderKey(ctx->DESC() != nullptr,
                             ctx->brackettedExpression());
  }
}

// ____________________________________________________________________________________
uint64_t Visitor::visit(Parser::LimitClauseContext* ctx) {
  return visit(ctx->integer());
}

// ____________________________________________________________________________________
uint64_t Visitor::visit(Parser::OffsetClauseContext* ctx) {
  return visit(ctx->integer());
}

// ____________________________________________________________________________________
uint64_t Visitor::visit(Parser::TextLimitClauseContext* ctx) {
  return visit(ctx->integer());
}

// ____________________________________________________________________________________
SparqlValues Visitor::visit(Parser::InlineDataOneVarContext* ctx) {
  SparqlValues values;
  values._variables.push_back(visit(ctx->var()));
  for (auto& dataBlockValue : ctx->dataBlockValue()) {
    values._values.push_back({visit(dataBlockValue)});
  }
  return values;
}

// ____________________________________________________________________________________
SparqlValues Visitor::visit(Parser::InlineDataFullContext* ctx) {
  SparqlValues values;
  values._variables = visitVector(ctx->var());
  values._values = visitVector(ctx->dataBlockSingle());
  if (std::any_of(values._values.begin(), values._values.end(),
                  [numVars = values._variables.size()](const auto& inner) {
                    return inner.size() != numVars;
                  })) {
    reportError(ctx,
                "The number of values in every data block must "
                "match the number of variables in a values clause.");
  }
  return values;
}

// ____________________________________________________________________________________
std::vector<TripleComponent> Visitor::visit(
    Parser::DataBlockSingleContext* ctx) {
  if (ctx->NIL()) {
    return {};
  }
  return visitVector(ctx->dataBlockValue());
}

// ____________________________________________________________________________________
TripleComponent Visitor::visit(Parser::DataBlockValueContext* ctx) {
  // TODO<Prashanth0703> Translate triple terms in `VALUES`.
  if (const auto* term = ctx->tripleTermData()) {
    reportNotSupported(term, "Triple terms in VALUES are");
  }
  // Return a string
  if (ctx->iri()) {
    return visit(ctx->iri());
  } else if (ctx->rdfLiteral()) {
    return RdfStringParser<TurtleParser<TokenizerCtre>>::parseTripleObject(
        visit(ctx->rdfLiteral()));
  } else if (ctx->numericLiteral()) {
    return std::visit(
        [](auto intOrDouble) { return TripleComponent{intOrDouble}; },
        visit(ctx->numericLiteral()).value_);
  } else if (ctx->UNDEF()) {
    return TripleComponent::UNDEF{};
  } else {
    AD_CORRECTNESS_CHECK(ctx->booleanLiteral());
    return TripleComponent{visit(ctx->booleanLiteral())};
  }
}

// ____________________________________________________________________________________
GraphPatternOperation Visitor::visit(Parser::MinusGraphPatternContext* ctx) {
  // As every group starts with no visible variables, these are exactly the
  // variables of the patterns that precede the MINUS clause in its group.
  auto visibleVariables = std::move(visibleVariables_);
  visibleVariables_.clear();
  auto child = visit(ctx->groupGraphPattern());
  GraphPatternOperation operation{parsedQuery::Minus{
      std::move(child), ad_utility::removeDuplicates(visibleVariables_),
      ad_utility::removeDuplicates(visibleVariables)}};
  // Make sure that the variables from the minus graph pattern are NOT added to
  // visible variables.
  visibleVariables_ = std::move(visibleVariables);
  return operation;
}

// ____________________________________________________________________________________
namespace {
GraphPattern wrap(GraphPatternOperation op,
                  const qlever::Allocator<Id>& allocator) {
  auto pattern = GraphPattern{allocator};
  pattern._graphPatterns.emplace_back(std::move(op));
  return pattern;
}
}  // namespace

// ____________________________________________________________________________________
GraphPatternOperation Visitor::visit(
    Parser::GroupOrUnionGraphPatternContext* ctx) {
  auto children = visitVector(ctx->groupGraphPattern());
  if (children.size() > 1) {
    // https://en.cppreference.com/w/cpp/algorithm/accumulate
    // a similar thing is done in QueryPlaner::uniteGraphPatterns
    auto foldOp = [this](GraphPatternOperation op1, GraphPattern op2) {
      return GraphPatternOperation{parsedQuery::Union{
          wrap(std::move(op1), allocator()), std::move(op2)}};
    };
    // TODO<joka921> QLever should support Nary UNIONs directly.
    return std::accumulate(std::next(children.begin(), 2), children.end(),
                           GraphPatternOperation{parsedQuery::Union{
                               std::move(children[0]), std::move(children[1])}},
                           foldOp);
  } else {
    return GraphPatternOperation{
        parsedQuery::GroupGraphPattern{std::move(children[0])}};
  }
}

// ____________________________________________________________________________________
template <typename Context>
void Visitor::warnOrThrowIfUnboundVariables(
    Context* ctx, const SparqlExpressionPimpl& expression,
    std::string_view clauseName) {
  // Note: We pass `excludeExists = true`, because the variables that occur only
  // inside the body of an `EXISTS` live in their own scope and thus need not be
  // bound by the surrounding query.
  for (const auto& var : expression.containedVariables(true)) {
    if (!ad_utility::contains(visibleVariables_, *var)) {
      auto message = absl::StrCat(
          "The variable ", var->name(), " was used in the expression of a ",
          clauseName, " clause but was not previously bound in the query");
      if (getRuntimeParameter<&RuntimeParameters::throwOnUnboundVariables_>()) {
        reportError(ctx, message);
      } else {
        parsedQuery_.addWarning(std::move(message));
      }
    }
  }
}

// ____________________________________________________________________________________
void Visitor::throwIfContainsAggregate(const antlr4::ParserRuleContext* ctx,
                                       const SparqlExpressionPimpl& expression,
                                       std::string_view clauseName) {
  if (expression.containsAggregate()) {
    reportError(
        ctx,
        absl::StrCat("Aggregate functions are not allowed in a ", clauseName,
                     " clause, they may only be used in SELECT, HAVING, "
                     "and ORDER BY clauses."));
  }
}

// ____________________________________________________________________________________
SparqlFilter Visitor::visit(Parser::FilterRContext* ctx) {
  // NOTE: We cannot add a warning or throw an exception if the FILTER
  // expression contains unbound variables, because the variables of the FILTER
  // might be bound after the filter appears in the query (which is perfectly
  // legal).
  auto expression = visitExpressionPimpl(ctx->constraint());
  throwIfContainsAggregate(ctx, expression, "FILTER");
  return SparqlFilter{std::move(expression)};
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::ConstraintContext* ctx) {
  return visitAlternative<ExpressionPtr>(
      ctx->brackettedExpression(), ctx->builtInCall(), ctx->functionCall());
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::FunctionCallContext* ctx) {
  return processIriFunctionCall(visit(ctx->iri()), visit(ctx->argList()),
                                ctx->argList()->DISTINCT() != nullptr, ctx);
}

// ____________________________________________________________________________________
qlm::vector<Visitor::ExpressionPtr> Visitor::visit(
    Parser::ArgListContext* ctx) {
  // Visit the expression of each argument (none for `NIL`). An optional
  // `DISTINCT` before the argument list is handled by `processIriFunctionCall`.
  return visitQlmVector(ctx->expression());
}

// ____________________________________________________________________________________
std::vector<ExpressionPtr> Visitor::visit(Parser::ExpressionListContext* ctx) {
  if (ctx->NIL()) {
    return {};
  }
  return visitVector(ctx->expression());
}

// ____________________________________________________________________________________
Triples Visitor::visit(Parser::ConstructTriplesContext* ctx) {
  auto result = visit(ctx->triplesSameSubject());
  if (ctx->constructTriples()) {
    ad_utility::appendVector(result, visit(ctx->constructTriples()));
  }
  return result;
}

// ____________________________________________________________________________________
Triples Visitor::visit(Parser::TriplesTemplateContext* ctx) {
  return ad_utility::flatten(visitVector(ctx->triplesSameSubject()));
}

// ____________________________________________________________________________________
Triples Visitor::visit(Parser::TriplesSameSubjectContext* ctx) {
  // TODO<Prashanth0703> Translate reified triples and annotations (SPARQL 1.2)
  // in templates and patterns. Until then, each of the visitors for a rule
  // that can contain one of them rejects it with a `NotSupportedException`.
  if (auto* block = ctx->reifiedTripleBlock()) {
    reportNotSupported(block->reifiedTriple(), "Reified triples are");
  }
  Triples triples;
  if (ctx->varOrTerm()) {
    GraphTerm subject = visit(ctx->varOrTerm());
    AD_CONTRACT_CHECK(ctx->propertyListNotEmpty());
    auto propertyList = visit(ctx->propertyListNotEmpty());
    for (auto& tuple : propertyList.first) {
      triples.push_back({subject, std::move(tuple[0]), std::move(tuple[1])});
    }
    ad_utility::appendVector(triples, std::move(propertyList.second));
  } else {
    AD_CORRECTNESS_CHECK(ctx->triplesNode());
    auto tripleNodes = visit(ctx->triplesNode());
    ad_utility::appendVector(triples, std::move(tripleNodes.second));
    AD_CONTRACT_CHECK(ctx->propertyList());
    auto propertyList = visit(ctx->propertyList());
    for (auto& tuple : propertyList.first) {
      triples.push_back(
          {tripleNodes.first, std::move(tuple[0]), std::move(tuple[1])});
    }
    ad_utility::appendVector(triples, std::move(propertyList.second));
  }
  return triples;
}

// ____________________________________________________________________________________
PredicateObjectPairsAndTriples Visitor::visit(
    Parser::PropertyListContext* ctx) {
  return ctx->propertyListNotEmpty() ? visit(ctx->propertyListNotEmpty())
                                     : PredicateObjectPairsAndTriples{
                                           PredicateObjectPairs{}, Triples{}};
}

// ____________________________________________________________________________________
PredicateObjectPairsAndTriples Visitor::visit(
    Parser::PropertyListNotEmptyContext* ctx) {
  PredicateObjectPairs triplesWithoutSubject;
  Triples additionalTriples;
  auto verbs = ctx->verb();
  auto objectLists = ctx->objectList();
  for (size_t i = 0; i < verbs.size(); i++) {
    // TODO use zip-style approach once C++ supports ranges
    auto objectList = visit(objectLists.at(i));
    auto verb = visit(verbs.at(i));
    for (auto& object : objectList.first) {
      triplesWithoutSubject.push_back({verb, std::move(object)});
    }
    ad_utility::appendVector(additionalTriples, std::move(objectList.second));
  }
  return {std::move(triplesWithoutSubject), std::move(additionalTriples)};
}

// ____________________________________________________________________________________
GraphTerm Visitor::visit(Parser::VerbContext* ctx) {
  if (ctx->varOrIri()) {
    return std::visit(ad_utility::staticCast<GraphTerm>,
                      visit(ctx->varOrIri()));
  } else {
    // Special keyword 'a'
    AD_CORRECTNESS_CHECK(ctx->getText() == "a");
    return GraphTerm{a};
  }
}

// ____________________________________________________________________________________
ObjectsAndTriples Visitor::visit(Parser::ObjectListContext* ctx) {
  Objects objects;
  Triples additionalTriples;
  auto objectContexts = ctx->objectR();
  for (auto& objectContext : objectContexts) {
    auto graphNode = visit(objectContext);
    ad_utility::appendVector(additionalTriples, std::move(graphNode.second));
    objects.push_back(std::move(graphNode.first));
  }
  return {std::move(objects), std::move(additionalTriples)};
}

// ____________________________________________________________________________________
SubjectOrObjectAndTriples Visitor::visit(Parser::ObjectRContext* ctx) {
  // The `annotation` rule also matches the empty input, so the context always
  // exists and has children only if there is an annotation.
  if (const auto* annotation = ctx->annotation();
      !annotation->children.empty()) {
    reportNotSupported(annotation, "Triple annotations are");
  }
  return visit(ctx->graphNode());
}

// ____________________________________________________________________________________
template <typename Context>
void Visitor::setMatchingWordAndScoreVisibleIfPresent(
    // If a triple `?var ql:contains-word "words"` or `?var ql:contains-entity
    // <entity>` is contained in the query, then the variable
    // `?ql_textscore_var` is implicitly created and visible in the query body.
    // Similarly, if a triple `?var ql:contains-word "words"` is contained in
    // the query, then the variable `ql_matchingword_var` is implicitly created
    // and visible in the query body.
    Context* ctx, const TripleWithPropertyPath& triple) {
  const auto& [subject, predicate, object] = triple;

  auto* var = std::get_if<Variable>(&subject);
  auto* propertyPath = std::get_if<PropertyPath>(&predicate);

  if (!var || !propertyPath) {
    return;
  }

  if (propertyPath->asString() == CONTAINS_WORD_PREDICATE) {
    std::string name = object.toSparql();
    if (!((ql::starts_with(name, '"') && ql::ends_with(name, '"')) ||
          (ql::starts_with(name, '\'') && ql::ends_with(name, '\'')))) {
      reportError(ctx,
                  "ql:contains-word has to be followed by a string in quotes");
    }
    for (std::string_view s : std::vector<std::string>(
             absl::StrSplit(name.substr(1, name.size() - 2), ' '))) {
      addVisibleVariable(var->getWordScoreVariable(s, ql::ends_with(s, '*')));
      if (!ql::ends_with(s, '*')) {
        continue;
      }
      addVisibleVariable(var->getMatchingWordVariable(
          ad_utility::utf8ToLower(s.substr(0, s.size() - 1))));
    }
  } else if (propertyPath->asString() == CONTAINS_ENTITY_PREDICATE) {
    if (const auto* entVar = std::get_if<Variable>(&object)) {
      addVisibleVariable(var->getEntityScoreVariable(*entVar));
    } else {
      addVisibleVariable(var->getEntityScoreVariable(object.toSparql()));
    }
  }
}

// ___________________________________________________________________________
std::vector<TripleWithPropertyPath> Visitor::visit(
    Parser::TriplesSameSubjectPathContext* ctx) {
  /*
  // If a triple `?var ql:contains-word "words"` or `?var ql:contains-entity
  // <entity>` is contained in the query, then the variable `?ql_textscore_var`
  // is implicitly created and visible in the query body.
  // Similarly if a triple `?var ql:contains-word "words"` is contained in the
  // query, then the variable `ql_matchingword_var` is implicitly created and
  // visible in the query body.
  auto setMatchingWordAndScoreVisibleIfPresent =
      [this, ctx](GraphTerm& subject, VarOrPath& predicate, GraphTerm& object) {
        auto* var = std::get_if<Variable>(&subject);
        auto* propertyPath = std::get_if<PropertyPath>(&predicate);

        if (!var || !propertyPath) {
          return;
        }

        if (propertyPath->asString() == CONTAINS_WORD_PREDICATE) {
          string name = object.toSparql();
          if (!((ql::starts_with(name, '"') && ql::ends_with(name, '"')) ||
                (ql::starts_with(name, '\'') && ql::ends_with(name, '\'')))) {
            reportError(
                ctx,
                "ql:contains-word has to be followed by a string in quotes");
          }
          for (std::string_view s : std::vector<std::string>(
                   absl::StrSplit(name.substr(1, name.size() - 2), ' '))) {
            if (!ql::ends_with(s, '*')) {
              continue;
            }
            addVisibleVariable(var->getMatchingWordVariable(
                ad_utility::utf8ToLower(s.substr(0, s.size() - 1))));
          }
        } else if (propertyPath->asString() == CONTAINS_ENTITY_PREDICATE) {
          if (const auto* entVar = std::get_if<Variable>(&object)) {
            addVisibleVariable(var->getScoreVariable(*entVar));
          } else {
            addVisibleVariable(var->getScoreVariable(object.toSparql()));
          }
        }
      };
      */

  // Assemble the final result from a set of given `triples` and possibly empty
  // `additionalTriples`, the given `subject` and the given pairs of
  // `[predicate, object]`
  using TripleVec = std::vector<TripleWithPropertyPath>;
  auto assembleResult = [this, ctx](TripleVec triples, GraphTerm subject,
                                    PathObjectPairs predicateObjectPairs,
                                    TripleVec additionalTriples) {
    addTriplesWithSubject(triples, subject, std::move(predicateObjectPairs));
    ql::ranges::copy(additionalTriples, std::back_inserter(triples));
    for (const auto& triple : triples) {
      setMatchingWordAndScoreVisibleIfPresent(ctx, triple);
    }
    return triples;
  };
  if (ctx->varOrTerm()) {
    auto subject = visit(ctx->varOrTerm());
    auto [tuples, triples] = visit(ctx->propertyListPathNotEmpty());
    return assembleResult(std::move(triples), std::move(subject),
                          std::move(tuples), {});
  } else {
    // A blank node property list, a collection, or a reified triple, each
    // followed by an optional property list.
    auto* block = ctx->reifiedTripleBlockPath();
    AD_CORRECTNESS_CHECK(block || ctx->triplesNodePath());
    auto [subject, result] =
        block ? visit(block->reifiedTriple()) : visit(ctx->triplesNodePath());
    auto additionalTriples =
        visit(block ? block->propertyListPath() : ctx->propertyListPath());
    if (additionalTriples.has_value()) {
      auto& [tuples, triples] = additionalTriples.value();
      return assembleResult(std::move(result), std::move(subject),
                            std::move(tuples), std::move(triples));
    } else {
      return assembleResult(std::move(result), std::move(subject), {}, {});
    }
  }
}

// ___________________________________________________________________________
std::optional<PathObjectPairsAndTriples> Visitor::visit(
    Parser::PropertyListPathContext* ctx) {
  return visitOptional(ctx->propertyListPathNotEmpty());
}

// ___________________________________________________________________________
PathObjectPairsAndTriples Visitor::visit(
    Parser::PropertyListPathNotEmptyContext* ctx) {
  PathObjectPairsAndTriples result;
  auto& [pairs, triples] = result;
  for (auto* tuple : ctx->tupleWithPath()) {
    auto [newPairs, newTriples] = visit(tuple);
    ql::ranges::move(newPairs, std::back_inserter(pairs));
    ql::ranges::move(newTriples, std::back_inserter(triples));
  }
  return result;
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::VerbPathContext* ctx) {
  return visit(ctx->path());
}

// ____________________________________________________________________________________
Variable Visitor::visit(Parser::VerbSimpleContext* ctx) {
  return visit(ctx->var());
}

// ____________________________________________________________________________________
PathObjectPairsAndTriples Visitor::visit(Parser::TupleWithPathContext* ctx) {
  VarOrPath predicate = visit(ctx->verbPathOrSimple());
  ObjectsAndPathTriples objectList = visit(ctx->objectListPath());
  // Add the triples for the annotations of the objects (SPARQL 1.2).
  auto objectContexts = ctx->objectListPath()->objectPath();
  for (size_t i = 0; i < objectContexts.size(); ++i) {
    // The `annotationPath` rule also matches the empty input, so the context
    // always exists and has children only if there is an annotation.
    if (auto* annotation = objectContexts[i]->annotationPath();
        !annotation->children.empty()) {
      ad_utility::appendVector(
          objectList.second,
          visitAnnotation(annotation, predicate, objectList.first[i]));
    }
  }
  auto predicateObjectPairs = joinPredicateAndObject(predicate, objectList);
  return {predicateObjectPairs, std::move(objectList.second)};
}

// ____________________________________________________________________________________
VarOrPath Visitor::visit(Parser::VerbPathOrSimpleContext* ctx) {
  return visitAlternative<ad_utility::sparql_types::VarOrPath>(
      ctx->verbPath(), ctx->verbSimple());
}

// ___________________________________________________________________________
ObjectsAndPathTriples Visitor::visit(Parser::ObjectListPathContext* ctx) {
  auto objectAndTriplesVec = visitVector(ctx->objectPath());
  // First collect all the objects.
  std::vector<GraphTerm> objects;
  ql::ranges::copy(
      objectAndTriplesVec | ql::views::transform(ad_utility::first),
      std::back_inserter(objects));

  // Collect all the triples. Node: `views::join` flattens the input.
  std::vector<TripleWithPropertyPath> triples;
  ql::ranges::copy(objectAndTriplesVec |
                       ql::views::transform(ad_utility::second) |
                       ql::views::join,
                   std::back_inserter(triples));
  return {std::move(objects), std::move(triples)};
}

// ____________________________________________________________________________________
SubjectOrObjectAndPathTriples Visitor::visit(Parser::ObjectPathContext* ctx) {
  // The annotation needs the subject and the predicate of the triple and is
  // translated by the visitor for `TupleWithPathContext`.
  return visit(ctx->graphNodePath());
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::PathContext* ctx) {
  return visit(ctx->pathAlternative());
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::PathAlternativeContext* ctx) {
  auto alternatives = visitVector(ctx->pathSequence());
  if (alternatives.size() == 1) {
    return std::move(alternatives.at(0));
  }
  return PropertyPath::makeAlternative(std::move(alternatives));
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::PathSequenceContext* ctx) {
  auto sequence = visitVector(ctx->pathEltOrInverse());
  if (sequence.size() == 1) {
    return std::move(sequence.at(0));
  }
  return PropertyPath::makeSequence(std::move(sequence));
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::PathEltContext* ctx) {
  PropertyPath p = visit(ctx->pathPrimary());

  if (ctx->pathMod()) {
    auto [min, max] = visit(ctx->pathMod());
    p = PropertyPath::makeWithLength(std::move(p), min, max);
  }
  return p;
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::PathEltOrInverseContext* ctx) {
  PropertyPath p = visit(ctx->pathElt());

  if (ctx->negationOperator) {
    p = PropertyPath::makeInverse(std::move(p));
  }

  return p;
}

// ____________________________________________________________________________________
std::pair<size_t, size_t> Visitor::visit(Parser::PathModContext* ctx) {
  if (ctx->pathSyntaxExtension()) {
    return visit(ctx->pathSyntaxExtension());
  }

  std::string mod = ctx->getText();
  if (mod == "*") {
    return {0, std::numeric_limits<size_t>::max()};
  } else if (mod == "+") {
    return {1, std::numeric_limits<size_t>::max()};
  } else {
    AD_CORRECTNESS_CHECK(mod == "?");
    return {0, 1};
  }
}

// ____________________________________________________________________________
std::pair<size_t, size_t> Visitor::visit(
    Parser::PathSyntaxExtensionContext* ctx) {
  // Syntax extension from
  // https://www.w3.org/TR/sparql11-property-paths/#path-syntax:
  //
  //   path{n}    Exactly n repetitions of `path`.
  //   path{n,m}  Between n and m repetitions of `path`.
  //   path{n,}   At least n repetitions of `path`.
  //   path{,n}   At most n repetitions of `path`.

  if (ctx->minMax()) {
    auto stepsMin = visit(ctx->minMax()->integer(0));
    auto stepsMax = visit(ctx->minMax()->integer(1));
    return {stepsMin, stepsMax};
  }

  if (ctx->exactLength()) {
    auto stepsExact = visit(ctx->exactLength()->integer());
    return {stepsExact, stepsExact};
  }

  if (ctx->onlyMin()) {
    auto stepsMin = visit(ctx->onlyMin()->integer());
    return {stepsMin, std::numeric_limits<size_t>::max()};
  }

  AD_CORRECTNESS_CHECK(ctx->onlyMax());
  auto stepsMax = visit(ctx->onlyMax()->integer());
  return {0, stepsMax};
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::PathPrimaryContext* ctx) {
  if (ctx->iri()) {
    return PropertyPath::fromIri(visit(ctx->iri()));
  } else if (ctx->path()) {
    return visit(ctx->path());
  } else if (ctx->pathNegatedPropertySet()) {
    return visit(ctx->pathNegatedPropertySet());
  } else {
    AD_CORRECTNESS_CHECK(ctx->getText() == "a");
    // Special keyword 'a'
    return PropertyPath::fromIri(a);
  }
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::PathNegatedPropertySetContext* ctx) {
  return PropertyPath::makeNegated(visitVector(ctx->pathOneInPropertySet()));
}

// ____________________________________________________________________________________
PropertyPath Visitor::visit(Parser::PathOneInPropertySetContext* ctx) {
  const std::string& text = ctx->getText();
  auto iri = [this, &text, ctx]() {
    if (ctx->iri()) {
      return visit(ctx->iri());
    }
    AD_CORRECTNESS_CHECK(text == "a" || text == "^a");
    return a;
  }();
  auto propertyPath = PropertyPath::fromIri(std::move(iri));
  if (ql::starts_with(text, "^")) {
    return PropertyPath::makeInverse(propertyPath);
  }
  return propertyPath;
}

// ____________________________________________________________________________________
uint64_t Visitor::visit(Parser::IntegerContext* ctx) {
  try {
    // unsigned long long int might be larger than 8 bytes as per the standard.
    // If that were the case this could lead to overflows.
    // TODO<joka921> Use `std::from_chars` but first check for the compiler
    //  support.
    static_assert(sizeof(unsigned long long int) == sizeof(uint64_t));
    return std::stoull(ctx->getText());
  } catch (const std::out_of_range&) {
    reportNotSupported(ctx, "Integer " + ctx->getText() +
                                " does not fit into 64 bits. This is ");
  }
}

// ____________________________________________________________________________________
SubjectOrObjectAndTriples Visitor::visit(Parser::TriplesNodeContext* ctx) {
  return visitAlternative<SubjectOrObjectAndTriples>(
      ctx->collection(), ctx->blankNodePropertyList());
}

// ____________________________________________________________________________________
SubjectOrObjectAndTriples Visitor::visit(
    Parser::BlankNodePropertyListContext* ctx) {
  GraphTerm term = newBlankNodeOrVariable();
  Triples triples;
  auto propertyList = visit(ctx->propertyListNotEmpty());
  for (auto& [predicate, object] : propertyList.first) {
    triples.push_back({term, std::move(predicate), std::move(object)});
  }
  ad_utility::appendVector(triples, std::move(propertyList.second));
  return {std::move(term), std::move(triples)};
}

// ____________________________________________________________________________________
SubjectOrObjectAndPathTriples Visitor::visit(
    Parser::TriplesNodePathContext* ctx) {
  return visitAlternative<SubjectOrObjectAndPathTriples>(
      ctx->blankNodePropertyListPath(), ctx->collectionPath());
}

// ____________________________________________________________________________________
SubjectOrObjectAndPathTriples Visitor::visit(
    Parser::BlankNodePropertyListPathContext* ctx) {
  auto subject = getNewInternalVariable();
  auto triples = visitPropertyListOfNestedSubject(
      subject, ctx->propertyListPathNotEmpty());
  return {std::move(subject), std::move(triples)};
}

// _____________________________________________________________________________
template <typename TripleType, typename Func>
TripleType Visitor::toRdfCollection(std::vector<TripleType> elements,
                                    Func iriStringToPredicate) {
  typename TripleType::second_type triples;
  GraphTerm nextTerm{Iri::fromIrirefValidated(
      "<http://www.w3.org/1999/02/22-rdf-syntax-ns#nil>")};
  for (auto& graphNode : ql::ranges::reverse_view(elements)) {
    GraphTerm currentTerm = newBlankNodeOrVariable();
    triples.push_back(
        {currentTerm,
         iriStringToPredicate(
             "<http://www.w3.org/1999/02/22-rdf-syntax-ns#first>"),
         std::move(graphNode.first)});
    triples.push_back({currentTerm,
                       iriStringToPredicate(
                           "<http://www.w3.org/1999/02/22-rdf-syntax-ns#rest>"),
                       std::move(nextTerm)});
    nextTerm = std::move(currentTerm);

    ad_utility::appendVector(triples, std::move(graphNode.second));
  }
  return {std::move(nextTerm), std::move(triples)};
}

// _____________________________________________________________________________
SubjectOrObjectAndTriples Visitor::visit(Parser::CollectionContext* ctx) {
  return toRdfCollection(visitVector(ctx->graphNode()),
                         [](const std::string& iri) {
                           return GraphTerm{Iri::fromIrirefValidated(iri)};
                         });
}

// _____________________________________________________________________________
SubjectOrObjectAndPathTriples Visitor::visit(
    Parser::CollectionPathContext* ctx) {
  return toRdfCollection(
      visitVector(ctx->graphNodePath()), [](std::string_view iri) {
        return PropertyPath::fromIri(
            ad_utility::triple_component::Iri::fromIriref(iri));
      });
}

// ____________________________________________________________________________________
SubjectOrObjectAndTriples Visitor::visit(Parser::GraphNodeContext* ctx) {
  if (const auto* triple = ctx->reifiedTriple()) {
    reportNotSupported(triple, "Reified triples are");
  }
  if (ctx->varOrTerm()) {
    return {visit(ctx->varOrTerm()), Triples{}};
  } else {
    AD_CORRECTNESS_CHECK(ctx->triplesNode());
    return visit(ctx->triplesNode());
  }
}

// ____________________________________________________________________________________
SubjectOrObjectAndPathTriples Visitor::visit(
    Parser::GraphNodePathContext* ctx) {
  if (auto* triple = ctx->reifiedTriple()) {
    return visit(triple);
  }
  if (ctx->varOrTerm()) {
    if (auto* tripleTerm = ctx->varOrTerm()->tripleTerm()) {
      return visitTripleTermPattern(tripleTerm);
    }
    return {visit(ctx->varOrTerm()), {}};
  } else {
    AD_CORRECTNESS_CHECK(ctx->triplesNodePath());
    return visit(ctx->triplesNodePath());
  }
}

// ____________________________________________________________________________________
GraphTerm Visitor::visit(Parser::VarOrTermContext* ctx) {
  return visitAlternative<GraphTerm>(ctx->var(), ctx->graphTerm(),
                                     ctx->tripleTerm());
}

// ____________________________________________________________________________________
GraphTerm Visitor::visit(const Parser::TripleTermContext* ctx) {
  // TODO<Prashanth0703> Translate the remaining triple terms: in a template
  // (needs a `GraphTerm` that can represent a triple term) and inside another
  // triple term (the index does not store nested triple terms). A triple term
  // in the subject position never matches, because an RDF triple cannot have a
  // triple term as its subject (SPARQL 1.2, definition of a triple pattern).
  reportNotSupported(ctx,
                     "A triple term <<( ... )>> that is not the object of a "
                     "triple pattern in a WHERE clause is");
}

// ____________________________________________________________________________________
template <typename Context>
GraphTerm Visitor::visitTripleTermComponent(Context* ctx) {
  if (ctx->var()) {
    return visit(ctx->var());
  } else if (ctx->iri()) {
    return visit(ctx->iri());
  } else if (ctx->blankNode()) {
    return visit(ctx->blankNode());
  } else if (ctx->tripleTerm()) {
    // Not supported, this call throws.
    visit(ctx->tripleTerm());
  }
  return visitAlternative<Literal>(ctx->numericLiteral(), ctx->booleanLiteral(),
                                   ctx->rdfLiteral());
}

// ____________________________________________________________________________________
Variable Visitor::addTripleTermPattern(
    std::vector<TripleWithPropertyPath>& triples,
    std::optional<GraphTerm> subject, GraphTerm predicate, GraphTerm object) {
  auto tripleTerm = getNewInternalVariable();
  if (subject.has_value()) {
    triples.push_back({tripleTerm, tripleTermSubject, std::move(*subject)});
  } else {
    tripleTermsWithoutSubject_.push_back(tripleTerm);
  }
  triples.push_back({tripleTerm, tripleTermPredicate, std::move(predicate)});
  triples.push_back({tripleTerm, tripleTermObject, std::move(object)});
  return tripleTerm;
}

// ____________________________________________________________________________________
void Visitor::addTriplesWithSubject(
    std::vector<TripleWithPropertyPath>& triples, const GraphTerm& subject,
    PathObjectPairs predicateObjectPairs) {
  for (auto& [predicate, object] : predicateObjectPairs) {
    triples.push_back({subject, std::move(predicate), std::move(object)});
  }
  for (auto& tripleTerm : tripleTermsWithoutSubject_) {
    triples.push_back({std::move(tripleTerm), tripleTermSubject, subject});
  }
  tripleTermsWithoutSubject_.clear();
}

// ____________________________________________________________________________________
std::vector<TripleWithPropertyPath> Visitor::visitPropertyListOfNestedSubject(
    const GraphTerm& subject, Parser::PropertyListPathNotEmptyContext* ctx) {
  auto outerTripleTerms = std::exchange(tripleTermsWithoutSubject_, {});
  auto [predicateObjects, triples] = visit(ctx);
  addTriplesWithSubject(triples, subject, std::move(predicateObjects));
  tripleTermsWithoutSubject_ = std::move(outerTripleTerms);
  return triples;
}

// ____________________________________________________________________________________
SubjectOrObjectAndPathTriples Visitor::visitTripleTermPattern(
    Parser::TripleTermContext* ctx) {
  std::vector<TripleWithPropertyPath> triples;
  auto subject = visitTripleTermComponent(ctx->tripleTermSubject());
  auto object = visitTripleTermComponent(ctx->tripleTermObject());
  auto tripleTerm = addTripleTermPattern(triples, std::move(subject),
                                         visit(ctx->verb()), std::move(object));
  return {std::move(tripleTerm), std::move(triples)};
}

// ____________________________________________________________________________________
SubjectOrObjectAndPathTriples Visitor::visit(
    Parser::ReifiedTripleContext* ctx) {
  // The subject or the object can be a reified triple, which then stands for
  // its reifier and has triples of its own.
  std::vector<TripleWithPropertyPath> triples;
  auto visitComponent = [this, &triples](auto* component) -> GraphTerm {
    if (auto* reifiedTriple = component->reifiedTriple()) {
      auto [reifier, reifierTriples] = visit(reifiedTriple);
      ad_utility::appendVector(triples, std::move(reifierTriples));
      return reifier;
    }
    return visitTripleTermComponent(component);
  };
  auto subject = visitComponent(ctx->reifiedTripleSubject());
  auto object = visitComponent(ctx->reifiedTripleObject());

  // The reified triple stands for its reifier, which reifies the triple term
  // with the given components.
  GraphTerm reifier = ctx->reifier() ? visit(ctx->reifier())
                                     : GraphTerm{getNewInternalVariable()};
  auto tripleTerm = addTripleTermPattern(triples, std::move(subject),
                                         visit(ctx->verb()), std::move(object));
  triples.push_back({reifier, rdfReifies, std::move(tripleTerm)});
  return {std::move(reifier), std::move(triples)};
}

// ____________________________________________________________________________________
GraphTerm Visitor::visit(Parser::ReifierContext* ctx) {
  auto* id = ctx->varOrReifierId();
  if (!id) {
    return getNewInternalVariable();
  }
  if (id->var()) {
    return visit(id->var());
  }
  return id->iri() ? GraphTerm{visit(id->iri())} : visit(id->blankNode());
}

// ____________________________________________________________________________________
std::vector<TripleWithPropertyPath> Visitor::visitAnnotation(
    Parser::AnnotationPathContext* ctx, const VarOrPath& predicate,
    const GraphTerm& object) {
  // The predicate of the annotated triple is the predicate of a triple term,
  // so it must be a variable or an IRI.
  auto predicateOfTripleTerm = [ctx, &predicate]() -> GraphTerm {
    if (const auto* var = std::get_if<Variable>(&predicate)) {
      return *var;
    }
    const auto& path = std::get<PropertyPath>(predicate);
    if (!path.isIri()) {
      reportError(ctx,
                  "The predicate of an annotated triple pattern must be a "
                  "variable or an IRI, but not a property path");
    }
    return Iri::fromIrirefValidated(path.getIri().toStringRepresentation());
  };
  auto predicateTerm = predicateOfTripleTerm();

  // Each reifier reifies the triple term of the annotated triple. An
  // annotation block states properties of the reifier directly before it, or
  // of a new reifier if there is none.
  //
  // NOTE: The subject of the annotated triple is not known here, so the
  // triple term gets its subject later, see `tripleTermsWithoutSubject_`.
  std::vector<TripleWithPropertyPath> triples;
  std::vector<GraphTerm> reifiers;
  bool previousIsReifier = false;
  for (auto* child : ctx->children) {
    if (auto* reifier = dynamic_cast<Parser::ReifierContext*>(child)) {
      reifiers.push_back(visit(reifier));
      previousIsReifier = true;
      continue;
    }
    auto* block = dynamic_cast<Parser::AnnotationBlockPathContext*>(child);
    AD_CORRECTNESS_CHECK(block);
    if (!previousIsReifier) {
      reifiers.emplace_back(getNewInternalVariable());
    }
    ad_utility::appendVector(
        triples, visitPropertyListOfNestedSubject(
                     reifiers.back(), block->propertyListPathNotEmpty()));
    previousIsReifier = false;
  }
  auto tripleTerm = addTripleTermPattern(triples, std::nullopt,
                                         std::move(predicateTerm), object);
  for (auto& reifier : reifiers) {
    triples.push_back({std::move(reifier), rdfReifies, tripleTerm});
  }
  return triples;
}

// ____________________________________________________________________________________
VarOrIri Visitor::visit(Parser::VarOrIriContext* ctx) {
  return visitAlternative<VarOrIri>(ctx->var(), ctx->iri());
}

// ____________________________________________________________________________________
GraphTerm Visitor::visit(Parser::GraphTermContext* ctx) {
  if (ctx->blankNode()) {
    return visit(ctx->blankNode());
  } else if (ctx->iri()) {
    return visit(ctx->iri());
  } else if (ctx->NIL()) {
    return Iri::fromIrirefValidated(
        "<http://www.w3.org/1999/02/22-rdf-syntax-ns#nil>");
  } else {
    return visitAlternative<Literal>(ctx->numericLiteral(),
                                     ctx->booleanLiteral(), ctx->rdfLiteral());
  }
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::ConditionalOrExpressionContext* ctx) {
  auto childContexts = ctx->conditionalAndExpression();
  auto children = visitVector(ctx->conditionalAndExpression());
  AD_CONTRACT_CHECK(!children.empty());
  auto result = std::move(children.front());
  std::for_each(children.begin() + 1, children.end(),
                [&result](ExpressionPtr& ptr) {
                  result = sparqlExpression::makeOrExpression(std::move(result),
                                                              std::move(ptr));
                });
  result->descriptor() = ctx->getText();
  return result;
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::ConditionalAndExpressionContext* ctx) {
  auto children = visitVector(ctx->valueLogical());
  AD_CONTRACT_CHECK(!children.empty());
  // Give each conjunct its original input as descriptor, for the FILTERs that
  // are split into their conjuncts (see
  // `SparqlExpressionPimpl::splitConjunction`).
  if (children.size() > 1) {
    for (auto&& [child, childCtx] :
         ::ranges::views::zip(children, ctx->valueLogical())) {
      child->descriptor() = getOriginalInputForContext(childCtx);
    }
  }
  auto result = std::move(children.front());
  std::for_each(children.begin() + 1, children.end(),
                [&result](ExpressionPtr& ptr) {
                  result = sparqlExpression::makeAndExpression(
                      std::move(result), std::move(ptr));
                });
  result->descriptor() = ctx->getText();
  return result;
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::ValueLogicalContext* ctx) {
  return visit(ctx->relationalExpression());
}

// ___________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::RelationalExpressionContext* ctx) {
  auto children = visitVector(ctx->numericExpression());

  if (ctx->expressionList()) {
    auto lhs = visitVector(ctx->numericExpression());
    AD_CORRECTNESS_CHECK(lhs.size() == 1);
    auto expressions = visit(ctx->expressionList());
    auto inExpression = std::make_unique<InExpression>(std::move(lhs.at(0)),
                                                       std::move(expressions));
    if (ctx->notToken) {
      return makeUnaryNegateExpression(std::move(inExpression));
    } else {
      return inExpression;
    }
  }
  AD_CONTRACT_CHECK(children.size() == 1 || children.size() == 2);
  if (children.size() == 1) {
    return std::move(children[0]);
  }

  auto make = [&](auto t) {
    using Expr = typename decltype(t)::type;
    return createExpression<Expr>(std::move(children[0]),
                                  std::move(children[1]));
  };

  std::string relation = ctx->children[1]->getText();
  if (relation == "=") {
    return make(ti<EqualExpression>);
  } else if (relation == "!=") {
    return make(ti<NotEqualExpression>);
  } else if (relation == "<") {
    return make(ti<LessThanExpression>);
  } else if (relation == ">") {
    return make(ti<GreaterThanExpression>);
  } else if (relation == "<=") {
    return make(ti<LessEqualExpression>);
  } else {
    AD_CORRECTNESS_CHECK(relation == ">=");
    return make(ti<GreaterEqualExpression>);
  }
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::NumericExpressionContext* ctx) {
  return visit(ctx->additiveExpression());
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::AdditiveExpressionContext* ctx) {
  auto result = visit(ctx->multiplicativeExpression());

  for (OperatorAndExpression& signAndExpression :
       visitVector(ctx->multiplicativeExpressionWithSign())) {
    switch (signAndExpression.operator_) {
      case Operator::Plus:
        result = sparqlExpression::makeAddExpression(
            std::move(result), std::move(signAndExpression.expression_));
        break;
      case Operator::Minus:
        result = sparqlExpression::makeSubtractExpression(
            std::move(result), std::move(signAndExpression.expression_));
        break;
      default:      // LCOV_EXCL_LINE
        AD_FAIL();  // LCOV_EXCL_LINE
    }
  }
  return result;
}

// ____________________________________________________________________________________
Visitor::OperatorAndExpression Visitor::visit(
    Parser::MultiplicativeExpressionWithSignContext* ctx) {
  return visitAlternative<OperatorAndExpression>(
      ctx->plusSubexpression(), ctx->minusSubexpression(),
      ctx->multiplicativeExpressionWithLeadingSignButNoSpace());
}

// ____________________________________________________________________________________
Visitor::OperatorAndExpression Visitor::visit(
    Parser::PlusSubexpressionContext* ctx) {
  return {Operator::Plus, visit(ctx->multiplicativeExpression())};
}

// ____________________________________________________________________________________
Visitor::OperatorAndExpression Visitor::visit(
    Parser::MinusSubexpressionContext* ctx) {
  return {Operator::Minus, visit(ctx->multiplicativeExpression())};
}

// ____________________________________________________________________________________
Visitor::OperatorAndExpression Visitor::visit(
    Parser::MultiplicativeExpressionWithLeadingSignButNoSpaceContext* ctx) {
  Operator op =
      ctx->numericLiteralPositive() ? Operator::Plus : Operator::Minus;

  // Helper function that inverts a number if  the leading sign of this
  // expression is `-`
  auto invertIfNecessary = [ctx](auto number) {
    return ctx->numericLiteralPositive() ? number : -number;
  };

  // Create the initial expression from a double literal
  auto createFromDouble = [&](double d) -> ExpressionPtr {
    return std::make_unique<sparqlExpression::IdExpression>(
        Id::makeFromDouble(invertIfNecessary(d)));
  };
  auto createFromInt = [&](int64_t i) -> ExpressionPtr {
    return std::make_unique<sparqlExpression::IdExpression>(
        Id::makeFromInt(invertIfNecessary(i)));
  };

  auto literalAsVariant = visitAlternative<IntOrDouble>(
      ctx->numericLiteralPositive(), ctx->numericLiteralNegative());

  auto expression = std::visit(
      ad_utility::OverloadCallOperator{createFromInt, createFromDouble},
      literalAsVariant);

  for (OperatorAndExpression& opAndExp :
       visitVector(ctx->multiplyOrDivideExpression())) {
    switch (opAndExp.operator_) {
      case Operator::Multiply:
        expression = sparqlExpression::makeMultiplyExpression(
            std::move(expression), std::move(opAndExp.expression_));
        break;
      case Operator::Divide:
        expression = sparqlExpression::makeDivideExpression(
            std::move(expression), std::move(opAndExp.expression_));
        break;
      default:      // LCOV_EXCL_LINE
        AD_FAIL();  // LCOV_EXCL_LINE
    }
  }
  return {op, std::move(expression)};
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::MultiplicativeExpressionContext* ctx) {
  auto result = visit(ctx->unaryExpression());

  for (OperatorAndExpression& opAndExp :
       visitVector(ctx->multiplyOrDivideExpression())) {
    switch (opAndExp.operator_) {
      case Operator::Multiply:
        result = sparqlExpression::makeMultiplyExpression(
            std::move(result), std::move(opAndExp.expression_));
        break;
      case Operator::Divide:
        result = sparqlExpression::makeDivideExpression(
            std::move(result), std::move(opAndExp.expression_));
        break;
      default:      // LCOV_EXCL_LINE
        AD_FAIL();  // LCOV_EXCL_LINE
    }
  }
  return result;
}

// ____________________________________________________________________________________
Visitor::OperatorAndExpression Visitor::visit(
    Parser::MultiplyOrDivideExpressionContext* ctx) {
  return visitAlternative<OperatorAndExpression>(ctx->multiplyExpression(),
                                                 ctx->divideExpression());
}

// ____________________________________________________________________________________
Visitor::OperatorAndExpression Visitor::visit(
    Parser::MultiplyExpressionContext* ctx) {
  return {Operator::Multiply, visit(ctx->unaryExpression())};
}

// ____________________________________________________________________________________
Visitor::OperatorAndExpression Visitor::visit(
    Parser::DivideExpressionContext* ctx) {
  return {Operator::Divide, visit(ctx->unaryExpression())};
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::UnaryExpressionContext* ctx) {
  auto child = visit(ctx->primaryExpression());
  if (ctx->children[0]->getText() == "-") {
    return sparqlExpression::makeUnaryMinusExpression(std::move(child));
  } else if (ctx->children[0]->getText() == "!") {
    return sparqlExpression::makeUnaryNegateExpression(std::move(child));
  } else {
    // no sign or an explicit '+'
    return child;
  }
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::PrimaryExpressionContext* ctx) {
  // TODO<Prashanth0703> Translate triple terms in expressions.
  if (const auto* term = ctx->exprTripleTerm()) {
    reportNotSupported(term, "Triple terms in expressions are");
  }
  using std::make_unique;
  using namespace sparqlExpression;

  if (ctx->rdfLiteral()) {
    auto tripleComponent =
        RdfStringParser<TurtleParser<TokenizerCtre>>::parseTripleObject(
            visit(ctx->rdfLiteral()));
    AD_CORRECTNESS_CHECK(!tripleComponent.isIri() &&
                         !tripleComponent.isBlankNode());
    if (tripleComponent.isLiteral()) {
      return make_unique<StringLiteralExpression>(tripleComponent.getLiteral());
    } else {
      return make_unique<IdExpression>(
          toValueIdIfNotString(tripleComponent, encodedIriManager_).value());
    }
  } else if (ctx->numericLiteral()) {
    auto integralWrapper = [](int64_t x) {
      return ExpressionPtr{make_unique<IdExpression>(Id::makeFromInt(x))};
    };
    auto doubleWrapper = [](double x) {
      return ExpressionPtr{make_unique<IdExpression>(Id::makeFromDouble(x))};
    };
    return std::visit(
        ad_utility::OverloadCallOperator{integralWrapper, doubleWrapper},
        visit(ctx->numericLiteral()).value_);
  } else if (ctx->booleanLiteral()) {
    return make_unique<IdExpression>(
        Id::makeFromBool(visit(ctx->booleanLiteral())));
  } else if (ctx->var()) {
    return make_unique<VariableExpression>(visit(ctx->var()));
  } else {
    return visitAlternative<ExpressionPtr>(
        ctx->builtInCall(), ctx->iriOrFunction(), ctx->brackettedExpression());
  }
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::BrackettedExpressionContext* ctx) {
  return visit(ctx->expression());
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::BuiltInCallContext* ctx) {
  if (ctx->aggregate()) {
    return visit(ctx->aggregate());
  } else if (ctx->regexExpression()) {
    return visit(ctx->regexExpression());
  } else if (ctx->langExpression()) {
    return visit(ctx->langExpression());
  } else if (ctx->substringExpression()) {
    return visit(ctx->substringExpression());
  } else if (ctx->strReplaceExpression()) {
    return visit(ctx->strReplaceExpression());
  } else if (ctx->existsFunc()) {
    return visit(ctx->existsFunc());
  } else if (ctx->notExistsFunc()) {
    return visit(ctx->notExistsFunc());
  }
  // Get the function name and the arguments. Note that we do not have to check
  // the number of arguments like for `processIriFunctionCall`, since the number
  // of arguments is fixed by the grammar and we wouldn't even get here if the
  // number were wrong. Hence only the `AD_CONTRACT_CHECK`s.
  AD_CONTRACT_CHECK(!ctx->children.empty());
  auto functionName = ad_utility::getLowercase(ctx->children[0]->getText());
  auto argList = visitVector(ctx->expression());
  using namespace sparqlExpression;
  // Create the expression using the matching factory function from
  // `NaryExpression.h`.
  auto createUnary = CPP_template_lambda(&argList)(typename F)(F function)(
      requires std::is_invocable_r_v<ExpressionPtr, F, ExpressionPtr>) {
    AD_CORRECTNESS_CHECK(argList.size() == 1, argList.size());
    return function(std::move(argList[0]));
  };

  auto createBinary = CPP_template_lambda(&argList)(typename F)(F function)(
      requires std::is_invocable_r_v<ExpressionPtr, F, ExpressionPtr,
                                     ExpressionPtr>) {
    AD_CORRECTNESS_CHECK(argList.size() == 2);
    return function(std::move(argList[0]), std::move(argList[1]));
  };

  auto createTernary = CPP_template_lambda(&argList)(typename F)(F function)(
      requires std::is_invocable_r_v<ExpressionPtr, F, ExpressionPtr,
                                     ExpressionPtr, ExpressionPtr>) {
    AD_CORRECTNESS_CHECK(argList.size() == 3);
    return function(std::move(argList[0]), std::move(argList[1]),
                    std::move(argList[2]));
  };
  if (functionName == "str") {
    return createUnary(&makeStrExpression);
  } else if (functionName == "iri" || functionName == "uri") {
    AD_CORRECTNESS_CHECK(argList.size() == 1, argList.size());
    return makeIriOrUriExpression(
        std::move(argList[0]),
        std::make_unique<IriExpression>(
            baseIri_.has_value()
                ? TripleComponent::Iri::fromUri(baseIri_.value())
                : TripleComponent::Iri{}));
  } else if (functionName == "strlang") {
    return createBinary(&makeStrLangTagExpression);
  } else if (functionName == "strdt") {
    return createBinary(&makeStrIriDtExpression);
  } else if (functionName == "strlen") {
    return createUnary(&makeStrlenExpression);
  } else if (functionName == "strbefore") {
    return createBinary(&makeStrBeforeExpression);
  } else if (functionName == "strafter") {
    return createBinary(&makeStrAfterExpression);
  } else if (functionName == "contains") {
    return createBinary(&makeContainsExpression);
  } else if (functionName == "strends") {
    return createBinary(&makeStrEndsExpression);
  } else if (functionName == "strstarts") {
    return createBinary(&makeStrStartsExpression);
  } else if (functionName == "ucase") {
    return createUnary(&makeUppercaseExpression);
  } else if (functionName == "lcase") {
    return createUnary(&makeLowercaseExpression);
  } else if (functionName == "year") {
    return createUnary(&makeYearExpression);
  } else if (functionName == "month") {
    return createUnary(&makeMonthExpression);
  } else if (functionName == "day") {
    return createUnary(&makeDayExpression);
  } else if (functionName == "tz") {
    return createUnary(&makeTimezoneStrExpression);
  } else if (functionName == "timezone") {
    return createUnary(&makeTimezoneExpression);
  } else if (functionName == "now") {
    AD_CONTRACT_CHECK(argList.empty());
    return std::make_unique<NowDatetimeExpression>(startTime_);
  } else if (functionName == "hours") {
    return createUnary(&makeHoursExpression);
  } else if (functionName == "minutes") {
    return createUnary(&makeMinutesExpression);
  } else if (functionName == "seconds") {
    return createUnary(&makeSecondsExpression);
  } else if (functionName == "md5") {
    return createUnary(&makeMD5Expression);
  } else if (functionName == "sha1") {
    return createUnary(&makeSHA1Expression);
  } else if (functionName == "sha256") {
    return createUnary(&makeSHA256Expression);
  } else if (functionName == "sha384") {
    return createUnary(&makeSHA384Expression);
  } else if (functionName == "sha512") {
    return createUnary(&makeSHA512Expression);
  } else if (functionName == "rand") {
    AD_CONTRACT_CHECK(argList.empty());
    return std::make_unique<RandomExpression>();
  } else if (functionName == "uuid") {
    AD_CONTRACT_CHECK(argList.empty());
    return std::make_unique<UuidExpression>();
  } else if (functionName == "struuid") {
    AD_CONTRACT_CHECK(argList.empty());
    return std::make_unique<StrUuidExpression>();
  } else if (functionName == "ceil") {
    return createUnary(&makeCeilExpression);
  } else if (functionName == "abs") {
    return createUnary(&makeAbsExpression);
  } else if (functionName == "round") {
    return createUnary(&makeRoundExpression);
  } else if (functionName == "floor") {
    return createUnary(&makeFloorExpression);
  } else if (functionName == "if") {
    return createTernary(&makeIfExpression);
  } else if (functionName == "coalesce") {
    AD_CORRECTNESS_CHECK(ctx->expressionList());
    return makeCoalesceExpression(visit(ctx->expressionList()));
  } else if (functionName == "encode_for_uri") {
    return createUnary(&makeEncodeForUriExpression);
  } else if (functionName == "concat") {
    AD_CORRECTNESS_CHECK(ctx->expressionList());
    return makeConcatExpression(visit(ctx->expressionList()));
  } else if (functionName == "isiri" || functionName == "isuri") {
    return createUnary(&makeIsIriExpression);
  } else if (functionName == "isblank") {
    return createUnary(&makeIsBlankExpression);
  } else if (functionName == "isliteral") {
    return createUnary(&makeIsLiteralExpression);
  } else if (functionName == "isnumeric") {
    return createUnary(&makeIsNumericExpression);
  } else if (functionName == "datatype") {
    return createUnary(&makeDatatypeExpression);
  } else if (functionName == "langmatches") {
    return createBinary(&makeLangMatchesExpression);
  } else if (functionName == "sameterm") {
    return createBinary(&makeSameTermExpression);
  } else if (functionName == "bound") {
    return makeBoundExpression(
        std::make_unique<VariableExpression>(visit(ctx->var())));
  } else if (functionName == "bnode") {
    if (ctx->NIL()) {
      return makeUniqueBlankNodeExpression();
    } else {
      return createUnary(&makeBlankNodeExpression);
    }
  } else {
    reportError(
        ctx,
        absl::StrCat("Built-in function \"", functionName,
                     "\"  not yet implemented; if you need it, just add it to ",
                     "SparqlQleverVisitor.cpp::visitTypesafe(Parser::"
                     "BuiltInCallContext ",
                     "following the already implemented functions there"));
  }
}

// _____________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::RegexExpressionContext* ctx) {
  const auto& exp = ctx->expression();
  const auto& numArgs = exp.size();
  AD_CONTRACT_CHECK(numArgs >= 2 && numArgs <= 3);
  auto flags = numArgs == 3 ? visitOptional(exp[2]) : std::nullopt;
  try {
    return makeRegexExpression(visit(exp[0]), visit(exp[1]),
                               std::move(flags).value_or(nullptr));
  } catch (const std::exception& e) {
    reportError(ctx, e.what());
  }
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::LangExpressionContext* ctx) {
  // The number of children for expression LANG() is fixed to one by the
  // grammar (or definition of the parser).
  return sparqlExpression::makeLangExpression(visit(ctx->expression()));
}

// ____________________________________________________________________________________
SparqlExpression::Ptr Visitor::visit(Parser::SubstringExpressionContext* ctx) {
  auto children = visitVector(ctx->expression());
  AD_CORRECTNESS_CHECK(children.size() == 2 || children.size() == 3);
  if (children.size() == 2) {
    children.push_back(
        std::make_unique<IdExpression>(Id::makeFromInt(Id::maxInt)));
  }
  AD_CONTRACT_CHECK(children.size() == 3);
  return sparqlExpression::makeSubstrExpression(std::move(children.at(0)),
                                                std::move(children.at(1)),
                                                std::move(children.at(2)));
}

// ____________________________________________________________________________________
SparqlExpression::Ptr Visitor::visit(Parser::StrReplaceExpressionContext* ctx) {
  auto children = visitVector(ctx->expression());
  AD_CORRECTNESS_CHECK(children.size() == 3 || children.size() == 4);
  return makeReplaceExpression(
      std::move(children.at(0)), std::move(children.at(1)),
      std::move(children.at(2)),
      children.size() == 4 ? std::move(children.at(3)) : nullptr);
}

// ____________________________________________________________________________
ExpressionPtr Visitor::visitExists(Parser::GroupGraphPatternContext* pattern,
                                   bool negate) {
  // The argument of 'EXISTS` is a `GroupGraphPattern` that is independent from
  // the rest of the query (except for the `FROM` and `FROM NAMED` clauses,
  // which also apply to the argument of `EXISTS`). It is therefore parsed in a
  // fresh query context.
  auto freshContextResult = visitInFreshQueryContext(pattern);
  ParsedQuery argumentOfExists = std::move(freshContextResult.parsedQuery_);
  SelectClause& selectClause = argumentOfExists.selectClause();
  // Even though we set the `SELECT` clause to `*`, we will limit the visible
  // variables to a potentially smaller subset when finishing the parsing of the
  // current group.
  selectClause.setAsterisk();
  // `ExistsExpression`s are not parsed like regular `SparqlExpression`s, so
  // they don't have a proper hierarchy of dependent variables. Because of that,
  // we need to manually add all variables that are visible after parsing the
  // body of `EXISTS`.
  for (const Variable& variable : freshContextResult.visibleVariables_) {
    selectClause.addVisibleVariable(variable);
  }
  argumentOfExists._rootGraphPattern = std::move(freshContextResult.result_);

  // The argument of `EXISTS` inherits the `FROM` and `FROM NAMED` clauses from
  // the outer query.
  argumentOfExists.datasetClauses_ = activeDatasetClauses_;
  auto exists = std::make_unique<sparqlExpression::ExistsExpression>(
      std::move(argumentOfExists));

  // Handle `NOT EXISTS` (which is syntactically distinct from `! EXISTS`) by
  // simply negating the `ExistsExpression`.
  if (negate) {
    return sparqlExpression::makeUnaryNegateExpression(std::move(exists));
  } else {
    return exists;
  }
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::ExistsFuncContext* ctx) {
  return visitExists(ctx->groupGraphPattern(), false);
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::NotExistsFuncContext* ctx) {
  return visitExists(ctx->groupGraphPattern(), true);
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::AggregateContext* ctx) {
  using namespace sparqlExpression;
  const auto& children = ctx->children;
  std::string functionName =
      ad_utility::getLowercase(children.at(0)->getText());

  const bool distinct = ql::ranges::any_of(children, [](auto* child) {
    return ad_utility::getLowercase(child->getText()) == "distinct";
  });
  // the only case that there is no child expression is COUNT(*), so we can
  // check this outside the if below.
  if (!ctx->expression()) {
    AD_CORRECTNESS_CHECK(functionName == "count");
    return makeCountStarExpression(distinct);
  }
  auto childExpression = visit(ctx->expression());
  auto makePtr = [&](auto t, auto&&... additionalArgs) {
    using ExpressionType = typename decltype(t)::type;
    ExpressionPtr result{std::make_unique<ExpressionType>(
        distinct, std::move(childExpression), AD_FWD(additionalArgs)...)};
    result->descriptor() = ctx->getText();
    return result;
  };

  if (functionName == "count") {
    return makePtr(ti<CountExpression>);
  } else if (functionName == "sum") {
    return makePtr(ti<SumExpression>);
  } else if (functionName == "max") {
    return makePtr(ti<MaxExpression>);
  } else if (functionName == "min") {
    return makePtr(ti<MinExpression>);
  } else if (functionName == "avg") {
    return makePtr(ti<AvgExpression>);
  } else if (functionName == "group_concat") {
    // Use a space as a default separator

    std::string separator;
    if (ctx->string()) {
      // TODO: The string rule also allow triple quoted strings with different
      //  escaping rules. These are currently not handled. They should be
      //  parsed into a typesafe format with a unique representation.
      separator = visit(ctx->string());
      // If there was a separator, we have to strip the quotation marks
      AD_CONTRACT_CHECK(separator.size() >= 2);
      separator = separator.substr(1, separator.size() - 2);
    } else {
      separator = " "s;
    }

    return makePtr(ti<GroupConcatExpression>, std::move(separator));
  } else if (functionName == "stdev") {
    // Warn once per query, also when `STDEV` occurs several times.
    static constexpr std::string_view deprecationWarning =
        "The non-standard STDEV aggregate is deprecated. Use the "
        "standard-conforming ql:stdev instead.";
    if (!ad_utility::contains(parsedQuery_.warnings(), deprecationWarning)) {
      parsedQuery_.addWarning(std::string{deprecationWarning});
    }
    return makePtr(ti<StdevExpression>);
  } else {
    AD_CORRECTNESS_CHECK(functionName == "sample");
    return makePtr(ti<SampleExpression>);
  }
}

// ____________________________________________________________________________________
ExpressionPtr Visitor::visit(Parser::IriOrFunctionContext* ctx) {
  // Case 1: Just an IRI.
  if (ctx->argList() == nullptr) {
    return std::make_unique<sparqlExpression::IriExpression>(visit(ctx->iri()));
  }
  // Case 2: Function call, where the function name is an IRI.
  return processIriFunctionCall(visit(ctx->iri()), visit(ctx->argList()),
                                ctx->argList()->DISTINCT() != nullptr, ctx);
}

// ____________________________________________________________________________________
std::string Visitor::visit(Parser::RdfLiteralContext* ctx) {
  // TODO: This should really be an RdfLiteral class that stores a unified
  //  version of the string, and the langtag/datatype separately.
  std::string ret = ctx->string()->getText();
  if (ctx->LANGTAG()) {
    ret += ctx->LANGTAG()->getText();
  } else if (ctx->iri()) {
    // TODO<joka921> Also unify the two Literal classes...
    ret += "^^" + visit(ctx->iri()).toStringRepresentation();
  }
  return ret;
}

// ____________________________________________________________________________________
Visitor::NumericLiteral Visitor::visit(Parser::NumericLiteralContext* ctx) {
  return {visitAlternative<IntOrDouble>(ctx->numericLiteralUnsigned(),
                                        ctx->numericLiteralPositive(),
                                        ctx->numericLiteralNegative()),
          ctx->getText()};
}

// ____________________________________________________________________________________
namespace {
// Parse the numeric literal `ctx` with the Turtle parser, which also parses the
// input of the index. That way, a literal has the same value in a query as in
// the index (for example, `1.0` is an `xsd:decimal` and hence a `double`, and
// not the integer `1`).
std::variant<int64_t, double> parseNumericLiteral(
    antlr4::ParserRuleContext* ctx) {
  auto text = ctx->getText();
  auto result = [ctx, &text]() -> TripleComponent {
    try {
      return RdfStringParser<TurtleParser<TokenizerCtre>>::parseTripleObject(
          text);
    } catch (const std::exception& e) {
      // The message of the Turtle parser has leading and trailing whitespace.
      SparqlQleverVisitor::reportError(
          ctx, absl::StrCat("Could not parse numeric literal \"", text,
                            "\": ", absl::StripAsciiWhitespace(e.what())));
    }
  }();
  if (result.isInt()) {
    return result.getInt();
  }
  AD_CORRECTNESS_CHECK(result.isDouble());
  return result.getDouble();
}
}  // namespace

// ____________________________________________________________________________________
std::variant<int64_t, double> Visitor::visit(
    Parser::NumericLiteralUnsignedContext* ctx) {
  return parseNumericLiteral(ctx);
}

// ____________________________________________________________________________________
std::variant<int64_t, double> Visitor::visit(
    Parser::NumericLiteralPositiveContext* ctx) {
  return parseNumericLiteral(ctx);
}

// ____________________________________________________________________________________
std::variant<int64_t, double> Visitor::visit(
    Parser::NumericLiteralNegativeContext* ctx) {
  return parseNumericLiteral(ctx);
}

// ____________________________________________________________________________________
bool Visitor::visit(Parser::BooleanLiteralContext* ctx) {
  return static_cast<bool>(ctx->BOOL_TRUE());
}

// ____________________________________________________________________________________
GraphTerm Visitor::visit(Parser::BlankNodeContext* ctx) {
  const auto& mode = treatBlankNodesAs_;
  if (mode == TreatBlankNodesAs::Illegal) {
    reportError(ctx,
                "Blank nodes are not allowed here according to SPARQL 1.1");
  }
  if (ctx->ANON()) {
    return newBlankNodeOrVariable();
  } else {
    AD_CORRECTNESS_CHECK(ctx->BLANK_NODE_LABEL());
    const std::string label = ctx->BLANK_NODE_LABEL()->getText();
    if (mode == TreatBlankNodesAs::BlankNodes) {
      // In this mode the label denotes an actual blank node in the data that is
      // constructed or inserted, not a variable, so the scoping rule for basic
      // graph patterns doesn't apply here. Repeating a label is in fact the
      // only way to refer to the same blank node twice.
      //
      // Strip `_:` prefix from string.
      constexpr size_t length = std::string_view{"_:"}.length();
      // `False` means the blank node is not automatically generated, but
      // explicitly specified in the query.
      return BlankNode{false, label.substr(length)};
    } else {
      AD_CORRECTNESS_CHECK(mode == TreatBlankNodesAs::InternalVariables);
      checkBlankNodeLabelIsNotReusedAcrossBasicGraphPatterns(label, ctx);
      return blankNodeToInternalVariable(label);
    }
  }
}

// ____________________________________________________________________________________
CPP_template_def(typename Ctx)(
    requires Visitor::voidWhenVisited<Visitor, Ctx>)
void Visitor::visitVector(const std::vector<Ctx*>& childContexts) {
  for (const auto& child : childContexts) {
    visit(child);
  }
}

// ____________________________________________________________________________________
CPP_template_def(typename Ctx)(
            requires CPP_NOT(Visitor::voidWhenVisited<Visitor, Ctx>))
[[nodiscard]] auto Visitor::visitVector(const std::vector<Ctx*>& childContexts)
    -> std::vector<decltype(visit(childContexts[0]))> {
  std::vector<decltype(visit(childContexts[0]))> children;
  for (const auto& child : childContexts) {
    children.emplace_back(visit(child));
  }
  return children;
}

// ____________________________________________________________________________
CPP_template_def(typename Ctx)(
            requires CPP_NOT(Visitor::voidWhenVisited<Visitor, Ctx>))
[[nodiscard]] auto Visitor::visitQlmVector(
    const std::vector<Ctx*>& childContexts)
    -> qlm::vector<decltype(visit(childContexts[0]))> {
  qlm::vector<decltype(visit(childContexts[0]))> children{allocator()};
  children.reserve(childContexts.size());
  for (const auto& child : childContexts) {
    children.emplace_back(visit(child));
  }
  return children;
}

// ____________________________________________________________________________________
template <typename Out, typename... Contexts>
Out Visitor::visitAlternative(Contexts*... ctxs) {
  // Check that exactly one of the `ctxs` is not `nullptr`.
  AD_CONTRACT_CHECK(1u == (... + static_cast<bool>(ctxs)));
  if constexpr (std::is_void_v<Out>) {
    (..., visitIf(ctxs));
  } else {
    std::optional<Out> out;
    // Visit the one `context` which is not null and write the result to
    // `out`.
    (..., visitIf<std::optional<Out>, Out>(&out, ctxs));
    return std::move(out.value());
  }
}

// ____________________________________________________________________________________
template <typename Ctx>
auto Visitor::visitOptional(Ctx* ctx) -> std::optional<decltype(visit(ctx))> {
  if (ctx) {
    return visit(ctx);
  } else {
    return std::nullopt;
  }
}

// ____________________________________________________________________________________
template <typename Target, typename Intermediate, typename Ctx>
void Visitor::visitIf(Target* target, Ctx* ctx) {
  if (ctx) {
    *target = Intermediate{visit(ctx)};
  }
}

// _____________________________________________________________________________
CPP_template_def(typename Ctx)(
    requires Visitor::voidWhenVisited<Visitor, Ctx>)
void Visitor::visitIf(Ctx* ctx) {
  if (ctx) {
    visit(ctx);
  }
}

// _____________________________________________________________________________
void Visitor::reportError(const antlr4::ParserRuleContext* ctx,
                          const std::string& msg) {
  throw InvalidSparqlQueryException{
      msg, ad_utility::antlr_utility::generateAntlrExceptionMetadata(ctx)};
}

// _____________________________________________________________________________
void Visitor::reportNotSupported(const antlr4::ParserRuleContext* ctx,
                                 const std::string& feature) {
  throw NotSupportedException{
      feature + " currently not supported by QLever.",
      ad_utility::antlr_utility::generateAntlrExceptionMetadata(ctx)};
}

// _____________________________________________________________________________
void SparqlQleverVisitor::visitWhereClause(
    Parser::WhereClauseContext* whereClauseContext, ParsedQuery& query) {
  if (!whereClauseContext) {
    return;
  }
  auto [pattern, visibleVariables] = visit(whereClauseContext);
  query._rootGraphPattern = std::move(pattern);
  query.registerVariablesVisibleInQueryBody(visibleVariables);
}

// _____________________________________________________________________________
TripleComponent SparqlQleverVisitor::graphTermToTripleComponentWithEncoding(
    const GraphTerm& graphTerm) const {
  return graphTerm.visit([this](const auto& element) -> TripleComponent {
    using T = std::decay_t<decltype(element)>;
    if constexpr (std::is_same_v<T, Variable>) {
      return element;
    } else if constexpr (std::is_same_v<T, Iri>) {
      // Try to encode the IRI first, otherwise use the standard conversion
      auto iriString = element.toSparql();
      if (auto encodedId = encodedIriManager_->encode(iriString)) {
        return *encodedId;
      }
      return RdfStringParser<TurtleParser<TokenizerCtre>>::parseTripleObject(
          iriString);
    } else if constexpr (std::is_same_v<T, Literal>) {
      return RdfStringParser<TurtleParser<TokenizerCtre>>::parseTripleObject(
          element.toSparql());
    } else {
      static_assert(std::is_same_v<T, BlankNode>);
      const auto& blankNode = element.toSparql();
      AD_CORRECTNESS_CHECK(ql::starts_with(blankNode, "_:"));
      return Variable{absl::StrCat(QLEVER_INTERNAL_BLANKNODE_VARIABLE_PREFIX,
                                   blankNode.substr(2))};
    }
  });
}
