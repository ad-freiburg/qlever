//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures
//  Author: Hannes Baumann <baumannh@informatik.uni-freiburg.de>

#include "./PrefilterExpressionTestHelpers.h"
#include "./SparqlExpressionTestHelpers.h"
#include "util/GTestHelpers.h"

using ad_utility::testing::BlankNodeId;
using ad_utility::testing::BoolId;
using ad_utility::testing::DoubleId;
using ad_utility::testing::IntId;
using ad_utility::testing::UndefId;
using ad_utility::testing::VocabId;

using namespace makeSparqlExpression;
using namespace makeFilterExpression;
using namespace makeFilterExpression::filterHelper;

namespace {
using namespace sparqlExpression;

//______________________________________________________________________________
// make `Literal`
const auto L = [](const std::string& content) -> Literal {
  return Literal::fromStringRepresentation(content);
};

//______________________________________________________________________________
// make `Iri`
const auto I = [](const std::string& content) -> Iri {
  return Iri::fromIriref(content);
};

//______________________________________________________________________________
struct TestDates {
  const Id referenceDate1 = DateId(DateParser, "1999-11-11");
  const Id referenceDate2 = DateId(DateParser, "2005-02-27");
};

//______________________________________________________________________________
// ASSERT EQUALITY
//______________________________________________________________________________
const auto equalityCheckPrefilterVectors =
    [](const std::vector<PrefilterExprVariablePair>& result,
       const std::vector<PrefilterExprVariablePair>& expected) -> void {
  ASSERT_EQ(result.size(), expected.size());
  const auto isEqualImpl = [](const PrefilterExprVariablePair& resPair,
                              const PrefilterExprVariablePair& expPair) {
    if (*resPair.first != *expPair.first || resPair.second != expPair.second) {
      std::stringstream stream;
      stream << "The following value pairs don't match:"
             << "\nRESULT: " << *resPair.first << "EXPECTED: " << *expPair.first
             << "RESULT: VARIABLE" << resPair.second.name()
             << "\nEXPECTED: VARIABLE" << expPair.second.name() << std::endl;
      ADD_FAILURE() << stream.str();
      return false;
    }
    return true;
  };
  ASSERT_TRUE(
      std::equal(result.begin(), result.end(), expected.begin(), isEqualImpl));
};

//______________________________________________________________________________
// `makeEvalAndEqualityCheck` creates a lambda that evaluates the provided
// `SparqlExpression` and checks in the following if the resulting vector
// contains the same
// `<PrefilterExpression, Variable>` pairs in the correct order. If no
// `<PrefilterExpression, Variable>` pair is provided, the expected value for
// the `SparqlExpression` is an empty vector.
auto makeEvalAndEqualityCheck(const LocalVocabContext& context) {
  return [&context](std::unique_ptr<SparqlExpression> sparqlExpr,
                    std::convertible_to<
                        PrefilterExprVariablePair> auto&&... prefilterArgs) {
    std::vector<PrefilterExprVariablePair> prefilterVarPair = {};
    if constexpr (sizeof...(prefilterArgs) > 0) {
      (prefilterVarPair.emplace_back(
           std::forward<PrefilterExprVariablePair>(prefilterArgs)),
       ...);
    }
    equalityCheckPrefilterVectors(
        sparqlExpr->getPrefilterExpressionForMetadata(context),
        std::move(prefilterVarPair));
  };
}

}  // namespace

//______________________________________________________________________________
// Test coverage for the default implementation of
// getPrefilterExpressionForMetadata.
TEST(GetPrefilterExpressionFromSparqlExpression,
     testGetPrefilterExpressionDefault) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  evalAndEqualityCheck(
      makeUnaryMinusExpression(makeOptLiteralSparqlExpr(IntId(0))));
  evalAndEqualityCheck(
      makeMultiplyExpression(makeOptLiteralSparqlExpr(DoubleId(11)),
                             makeOptLiteralSparqlExpr(DoubleId(3))));
  evalAndEqualityCheck(
      makeStrEndsExpression(makeOptLiteralSparqlExpr(L("\"Freiburg\"")),
                            makeOptLiteralSparqlExpr(L("\"burg\""))));
  evalAndEqualityCheck(
      makeIsIriExpression(makeOptLiteralSparqlExpr(I("<IriIri>"))));
  evalAndEqualityCheck(
      makeLogExpression(makeOptLiteralSparqlExpr(DoubleId(8))));
  evalAndEqualityCheck(
      makeStrIriDtExpression(makeOptLiteralSparqlExpr(L("\"test\"")),
                             makeOptLiteralSparqlExpr(I("<test_iri>"))));
}

//______________________________________________________________________________
// Check that the (Sparql) RelationalExpression returns the expected
// PrefilterExpression.
TEST(GetPrefilterExpressionFromSparqlExpression,
     getPrefilterExpressionFromSparqlRelational) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  const TestDates dt{};
  const Variable var = Variable{"?x"};
  // ?x == BooldId(true) (RelationalExpression Sparql)
  // expected: <(== BoolId(true)), ?x> (PrefilterExpression, Variable)
  evalAndEqualityCheck(eqSprql(var, BoolId(true)), pr(eq(BoolId(true)), var));
  // For BoolId(true) == ?x we expect the same PrefilterExpression pair.
  evalAndEqualityCheck(eqSprql(BoolId(true), var), pr(eq(BoolId(true)), var));
  // ?x != BooldId(true) (RelationalExpression Sparql)
  // expected: <(!= BoolId(true)), ?x> (PrefilterExpression, Variable)
  evalAndEqualityCheck(neqSprql(var, BoolId(false)),
                       pr(neq(BoolId(false)), var));
  // Same expected value for BoolId(true) != ?x.
  evalAndEqualityCheck(neqSprql(BoolId(false), var),
                       pr(neq(BoolId(false)), var));
  // ?x >= IntId(1)
  // expected: <(>= IntId(1)), ?x>
  evalAndEqualityCheck(geSprql(var, IntId(1)), pr(ge(IntId(1)), var));
  // IntId(1) <= ?x
  // expected: <(>= IntId(1)), ?x>
  evalAndEqualityCheck(leSprql(IntId(1), var), pr(ge(IntId(1)), var));
  // ?x > IntId(1)
  // expected: <(> IntId(1)), ?x>
  evalAndEqualityCheck(gtSprql(var, IntId(1)), pr(gt(IntId(1)), var));
  // VocabId(10) != ?x
  // expected: <(!= VocabId(10)), ?x>
  evalAndEqualityCheck(neqSprql(VocabId(10), var), pr(neq(VocabId(10)), var));
  // BlankNodeId(1) > ?x
  // expected: <(< BlankNodeId(1)), ?x>
  evalAndEqualityCheck(geSprql(BlankNodeId(1), var),
                       pr(le(BlankNodeId(1)), var));
  // ?x < BlankNodeId(1)
  // expected: <(< BlankNodeId(1)), ?x>
  evalAndEqualityCheck(ltSprql(var, BlankNodeId(1)),
                       pr(lt(BlankNodeId(1)), var));
  // ?x <= referenceDate1
  // expected: <(<= referenceDate1), ?x>
  evalAndEqualityCheck(leSprql(var, dt.referenceDate1),
                       pr(le(dt.referenceDate1), var));
  // referenceDate1 >= ?x
  // expected: <(<= referenceDate1), ?x>
  evalAndEqualityCheck(geSprql(dt.referenceDate1, var),
                       pr(le(dt.referenceDate1), var));
  // DoubleId(10.2) < ?x
  // expected: <(> DoubleId(10.2)), ?x>
  evalAndEqualityCheck(ltSprql(DoubleId(10.2), var),
                       pr(gt(DoubleId(10.2)), var));
  // ?x > DoubleId(10.2)
  // expected: <(> DoubleId(10.2)), ?x>
  evalAndEqualityCheck(gtSprql(var, DoubleId(10.2)),
                       pr(gt(DoubleId(10.2)), var));
}

//______________________________________________________________________________
// Regression test for https://github.com/ad-freiburg/qlever/issues/3255 and for
// the `FILTER(?unit = wd:Q11570)` part of
// https://github.com/ad-freiburg/qlever/issues/3359: An encodable IRI yields a
// reference value of datatype `EncodedVal`. This is required for
// `FILTER(?x = <encodedIri>)` to keep the blocks of an index scan sorted by
// `?x` that contain encoded IRIs.
TEST(GetPrefilterExpressionFromSparqlExpression,
     getPrefilterExpressionForEncodedIri) {
  ad_utility::testing::TestIndexConfig config;
  config.encodedPrefixesWithoutAngleBrackets = {"http://example.org/"};
  auto* qec = ad_utility::testing::getQec(std::move(config));
  const auto& context = qec->getLocalVocabContext();
  auto evalAndEqualityCheck = makeEvalAndEqualityCheck(context);
  const Variable var = Variable{"?x"};

  // Matches an encoded prefix and is followed only by digits, hence encodable.
  const Iri encodedIri = I("<http://example.org/42>");
  const auto encodedId =
      context.encodeAsId(encodedIri.toStringRepresentation());
  ASSERT_TRUE(encodedId.has_value());
  ASSERT_EQ(encodedId.value().getDatatype(), Datatype::EncodedVal);
  // ?x == <http://example.org/42>
  // expected: <(== EncodedVal(42)), ?x>
  evalAndEqualityCheck(eqSprql(var, encodedIri),
                       pr(eq(encodedId.value()), var));
  // Same expected value for <http://example.org/42> == ?x.
  evalAndEqualityCheck(eqSprql(encodedIri, var),
                       pr(eq(encodedId.value()), var));

  // A non-encodable IRI still yields a `LocalVocabEntry`.
  const std::string nonEncodedIriStr = "<http://example.org/noDigits>";
  const Iri nonEncodedIri = I(nonEncodedIriStr);
  ASSERT_FALSE(
      context.encodeAsId(nonEncodedIri.toStringRepresentation()).has_value());
  evalAndEqualityCheck(eqSprql(var, nonEncodedIri),
                       pr(eq(LVE(nonEncodedIriStr, context)), var));
}

//______________________________________________________________________________
// More complex relational SparqlExpressions for which
// getPrefilterExpressionForMetadata should yield a vector containing the actual
// corresponding PrefilterExpression values.
TEST(GetPrefilterExpressionFromSparqlExpression,
     getPrefilterExpressionsToComplexSparqlExpressions) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  const Variable varX = Variable{"?x"};
  const Variable varY = Variable{"?y"};
  const Variable varZ = Variable{"?z"};
  // ?x >= 10 AND ?x != 20
  // expected prefilter pairs:
  // {<((>= 10) AND (!= 20)), ?x>}
  evalAndEqualityCheck(
      andSprqlExpr(geSprql(varX, IntId(10)), neqSprql(varX, IntId(20))),
      pr(andExpr(ge(IntId(10)), neq(IntId(20))), varX));
  // ?x >= "berlin" AND ?x != "hamburg"
  // expected prefilter pairs:
  // {<((>= "berlin") AND (!= "hamburg")), ?x>}
  evalAndEqualityCheck(
      andSprqlExpr(geSprql(varX, L("\"berlin\"")),
                   neqSprql(varX, L("\"hamburg\""))),
      pr(andExpr(ge(LVE("\"berlin\"", qec->getLocalVocabContext())),
                 neq(LVE("\"hamburg\"", qec->getLocalVocabContext()))),
         varX));
  // ?z > <iri> AND ?y > 0 AND ?x < 30.00
  // expected prefilter pairs
  // {<(< 30.00), ?x>, <(> 0), ?y>, <(> <iri>), ?z>}
  evalAndEqualityCheck(andSprqlExpr(andSprqlExpr(gtSprql(varZ, I("<iri>")),
                                                 gtSprql(varY, IntId(0))),
                                    ltSprql(varX, DoubleId(30.00))),
                       pr(lt(DoubleId(30.00)), varX), pr(gt(IntId(0)), varY),
                       pr(gt(LVE("<iri>", qec->getLocalVocabContext())), varZ));

  // ?x == VocabId(10) AND ?y >= VocabId(10)
  // expected prefilter pairs:
  // {<(== VocabId(10)), ?x>, <(>= VocabId(10)), ?y>}
  evalAndEqualityCheck(
      andSprqlExpr(eqSprql(varX, VocabId(10)), geSprql(varY, VocabId(10))),
      pr(eq(VocabId(10)), varX), pr(ge(VocabId(10)), varY));
  // !(?x >= 10 OR ?x <= 0)
  // expected prefilter pairs:
  // {<!(?x >= 10 OR ?x <= 0), ?x>}
  evalAndEqualityCheck(notSprqlExpr(orSprqlExpr(geSprql(varX, IntId(10)),
                                                leSprql(varX, IntId(0)))),
                       pr(notExpr(orExpr(ge(IntId(10)), le(IntId(0)))), varX));
  // !(?z == VocabId(10) AND ?z >= VocabId(20))
  // expected prefilter pairs:
  // {<!(?z == VocabId(10) AND ?z >= VocabId(20)) , ?z>}
  evalAndEqualityCheck(
      notSprqlExpr(
          andSprqlExpr(eqSprql(varZ, VocabId(10)), geSprql(varZ, VocabId(20)))),
      pr(notExpr(andExpr(eq(VocabId(10)), ge(VocabId(20)))), varZ));
  // (?x == VocabId(10) AND ?z == VocabId(0)) AND ?y != DoubleId(22.1)
  // expected prefilter pairs:
  // {<(==VocabId(10)) , ?x>, <(!=DoubleId(22.1)), ?y>, <(==VocabId(0)), ?z>}
  evalAndEqualityCheck(andSprqlExpr(andSprqlExpr(eqSprql(VocabId(10), varX),
                                                 eqSprql(varZ, VocabId(0))),
                                    neqSprql(DoubleId(22.1), varY)),
                       pr(eq(VocabId(10)), varX), pr(neq(DoubleId(22.1)), varY),
                       pr(eq(VocabId(0)), varZ));
  // (?z >= 1000 AND ?x == "hamburg") OR ?z >= 10000
  // expected prefilter pairs:
  // {<((>=1000) OR (>= 10000)), ?z>}
  evalAndEqualityCheck(
      orSprqlExpr(andSprqlExpr(geSprql(varZ, IntId(1000)),
                               eqSprql(varX, L("\"hamburg\""))),
                  geSprql(varZ, IntId(10000))),
      pr(orExpr(ge(IntId(1000)), ge(IntId(10000))), varZ));
  // !((?z <= VocabId(10) OR ?y <= "world") OR ?x <= VocabId(10))
  // expected prefilter pairs:
  // {<!(<= VocabId(10)), ?x>, <!(<= VocabId(10)), ?y>, <!(<= VocabId(10)), ?z>}
  evalAndEqualityCheck(
      notSprqlExpr(orSprqlExpr(orSprqlExpr(leSprql(varZ, VocabId(10)),
                                           leSprql(varY, L("\"world\""))),
                               leSprql(varX, VocabId(10)))),
      pr(notExpr(le(VocabId(10))), varX),
      pr(notExpr(le(LVE("\"world\"", qec->getLocalVocabContext()))), varY),
      pr(notExpr(le(VocabId(10))), varZ));
  // ?x >= 10 AND ?y >= 10
  // expected prefilter pairs:
  // {<(>= 10), ?x>, <(>= 10), ?y>}
  evalAndEqualityCheck(
      andSprqlExpr(geSprql(varX, IntId(10)), geSprql(varY, IntId(10))),
      pr(ge(IntId(10)), varX), pr(ge(IntId(10)), varY));
  // ?x <= 0 AND ?y <= 0
  // expected prefilter pairs:
  // {<(<= 0), ?x>, <(<= 0), ?y>}
  evalAndEqualityCheck(
      andSprqlExpr(leSprql(varX, IntId(0)), leSprql(varY, IntId(0))),
      pr(le(IntId(0)), varX), pr(le(IntId(0)), varY));
  // (?x >= 10 AND ?y >= 10) OR (?x <= 0 AND ?y <= 0)
  // expected prefilter pairs:
  // {<((>= 10) OR (<= 0)), ?x> <(>= 10) OR (<= 0)), ?y>}
  evalAndEqualityCheck(
      orSprqlExpr(
          andSprqlExpr(geSprql(varX, IntId(10)), geSprql(varY, IntId(10))),
          andSprqlExpr(leSprql(varX, IntId(0)), leSprql(varY, IntId(0)))),
      pr(orExpr(ge(IntId(10)), le(IntId(0))), varX),
      pr(orExpr(ge(IntId(10)), le(IntId(0))), varY));
  // !(?x >= 10 OR ?y >= 10) OR !(?x <= 0 OR ?y <= 0)
  // expected prefilter pairs:
  // {<((!(>= 10) OR !(<= 0))), ?x> <(!(>= 10) OR !(<= 0))), ?y>}
  evalAndEqualityCheck(
      orSprqlExpr(notSprqlExpr(orSprqlExpr(geSprql(varX, IntId(10)),
                                           geSprql(varY, IntId(10)))),
                  notSprqlExpr(orSprqlExpr(leSprql(varX, IntId(0)),
                                           leSprql(varY, IntId(0))))),
      pr(orExpr(notExpr(ge(IntId(10))), notExpr(le(IntId(0)))), varX),
      pr(orExpr(notExpr(ge(IntId(10))), notExpr(le(IntId(0)))), varY));
  // !(?x == <iri/ref1> OR ?x == <iri/ref10>) AND !(?z >= 10.00 OR ?y == false)
  // expected prefilter pairs:
  // {<!((== <iri/ref1>) OR (== <iri/ref10>)), ?x>, <!(== false), ?y>,
  // <!(>= 10), ?z>}
  evalAndEqualityCheck(
      andSprqlExpr(notSprqlExpr(orSprqlExpr(eqSprql(varX, I("<iri/ref1>")),
                                            eqSprql(varX, I("<iri/ref10>")))),
                   notSprqlExpr(orSprqlExpr(geSprql(varZ, DoubleId(10)),
                                            eqSprql(varY, BoolId(false))))),
      pr(notExpr(orExpr(eq(LVE("<iri/ref1>", qec->getLocalVocabContext())),
                        eq(LVE("<iri/ref10>", qec->getLocalVocabContext())))),
         varX),
      pr(notExpr(eq(BoolId(false))), varY),
      pr(notExpr(ge(DoubleId(10))), varZ));
  // !(!(?x >= 10 AND ?y >= 10)) OR !(!(?x <= 0 AND ?y <= 0))
  // expected prefilter pairs:
  // {<(!!(>= 10) OR !!(<= 0)), ?x>, <(!!(>= 10) OR !!(<= 0)) ,?y>}
  evalAndEqualityCheck(
      orSprqlExpr(notSprqlExpr(notSprqlExpr(andSprqlExpr(
                      geSprql(varX, IntId(10)), geSprql(varY, IntId(10))))),
                  notSprqlExpr(notSprqlExpr(andSprqlExpr(
                      leSprql(varX, IntId(0)), leSprql(varY, IntId(0)))))),
      pr(orExpr(notExpr(notExpr(ge(IntId(10)))),
                notExpr(notExpr(le(IntId(0))))),
         varX),
      pr(orExpr(notExpr(notExpr(ge(IntId(10)))),
                notExpr(notExpr(le(IntId(0))))),
         varY));
  // !((?x >= VocabId(0) AND ?x <= VocabId(10)) OR !(?x != VocabId(99)))
  // expected prefilter pairs:
  // {<!(((>= VocabId(0)) AND (<= VocabId(10))) OR !(!= VocabId(99))) , ?x>}
  evalAndEqualityCheck(
      notSprqlExpr(orSprqlExpr(
          andSprqlExpr(geSprql(varX, VocabId(0)), leSprql(varX, VocabId(10))),
          notSprqlExpr(neqSprql(varX, VocabId(99))))),
      pr(notExpr(orExpr(andExpr(ge(VocabId(0)), le(VocabId(10))),
                        notExpr(neq(VocabId(99))))),
         varX));
  // !((?y >= VocabId(0) AND ?y <= "W") OR !(?x >= <iri>))
  // expected prefilter pairs:
  // {<!((>= VocabId(0)) AND (<= "W"), ?y>, <!(!(>= <iri>)), ?x>}
  evalAndEqualityCheck(
      notSprqlExpr(orSprqlExpr(
          andSprqlExpr(geSprql(varY, VocabId(0)), leSprql(varY, L("\"W\""))),
          notSprqlExpr(geSprql(varX, I("<iri>"))))),
      pr(notExpr(notExpr(ge(LVE("<iri>", qec->getLocalVocabContext())))), varX),
      pr(notExpr(andExpr(ge(VocabId(0)),
                         le(LVE("\"W\"", qec->getLocalVocabContext())))),
         varY));
  // ?z >= 10 AND ?z <= 100 AND ?x >= 10 AND ?x != 50 AND !(?y <= 10) AND
  // !(?city <= VocabId(1000) OR ?city == VocabId(1005))
  // expected prefilter pairs:
  // {<!((<= VocabId(1000)) OR (== VocabId(1005))), ?city>, <((>= 10) AND (!=
  // 50)), ?x>, <!(<= 10), ?y>, <((>= 10) AND (<= 100)), ?z>}
  evalAndEqualityCheck(
      andSprqlExpr(
          andSprqlExpr(
              andSprqlExpr(geSprql(varZ, IntId(10)), leSprql(varZ, IntId(100))),
              andSprqlExpr(andSprqlExpr(geSprql(varX, IntId(10)),
                                        neqSprql(varX, IntId(50))),
                           notSprqlExpr(leSprql(varY, IntId(10))))),
          notSprqlExpr(orSprqlExpr(leSprql(Variable{"?city"}, VocabId(1000)),
                                   eqSprql(Variable{"?city"}, VocabId(1005))))),
      pr(notExpr(orExpr(le(VocabId(1000)), eq(VocabId(1005)))),
         Variable{"?city"}),
      pr(andExpr(ge(IntId(10)), neq(IntId(50))), varX),
      pr(notExpr(le(IntId(10))), varY),
      pr(andExpr(ge(IntId(10)), le(IntId(100))), varZ));
  // ?x >= 10 OR (?x >= -10 AND ?x < 0.00)
  // expected prefilter pairs:
  // {<((>= 10) OR ((>= -10) AND (< 0.00))), ?x>}
  evalAndEqualityCheck(
      orSprqlExpr(geSprql(varX, IntId(10)),
                  andSprqlExpr(geSprql(varX, IntId(-10)),
                               ltSprql(varX, DoubleId(0.00)))),
      pr(orExpr(ge(IntId(10)), andExpr(ge(IntId(-10)), lt(DoubleId(0.00)))),
         varX));
  // !(!(?x >= 10) OR !!(?x >= -10 AND ?x < 0.00))
  // expected prefilter pairs:
  // {<!(!(>= 10) OR !!((>= -10) AND (< 0.00))), ?x>}
  evalAndEqualityCheck(
      notSprqlExpr(orSprqlExpr(
          notSprqlExpr(geSprql(varX, IntId(10))),
          notSprqlExpr(notSprqlExpr(andSprqlExpr(
              geSprql(varX, IntId(-10)), ltSprql(varX, DoubleId(0.00))))))),
      pr(notExpr(orExpr(
             notExpr(ge(IntId(10))),
             notExpr(notExpr(andExpr(ge(IntId(-10)), lt(DoubleId(0.00))))))),
         varX));
  // ?y != ?x AND ?x >= 10
  // expected prefilter pairs:
  // {<(>= 10), ?x>}
  evalAndEqualityCheck(
      andSprqlExpr(neqSprql(varY, varX), geSprql(varX, IntId(10))),
      pr(ge(IntId(10)), varX));
  evalAndEqualityCheck(
      andSprqlExpr(geSprql(varX, IntId(10)), neqSprql(varY, varX)),
      pr(ge(IntId(10)), varX));
}

// Test that `sameTerm(?x, <constant>)` reuses the prefilter of
// `?x = <constant>`, and that there is no prefilter where that would be wrong.
TEST(GetPrefilterExpressionFromSparqlExpression, getPrefilterExprForSameTerm) {
  auto* qec = ad_utility::testing::getQec();
  const auto& context = qec->getLocalVocabContext();
  auto evalAndEqualityCheck = makeEvalAndEqualityCheck(context);
  const Variable varX{"?x"};
  const Variable varY{"?y"};

  // `sameTerm` is symmetric, so check that `sameTerm(arg0, arg1)` and
  // `sameTerm(arg1, arg0)` both yield the `expected` pairs.
  auto checkBothOrders =
      [&evalAndEqualityCheck](
          const auto& arg0, const auto& arg1,
          const std::same_as<PrefilterExprVariablePair> auto&... expected) {
        [[maybe_unused]] auto copy = [](const PrefilterExprVariablePair& pair) {
          return PrefilterExprVariablePair{pair.first->clone(), pair.second};
        };
        evalAndEqualityCheck(sameTermSprql(arg0, arg1), copy(expected)...);
        evalAndEqualityCheck(sameTermSprql(arg1, arg0), copy(expected)...);
      };

  checkBothOrders(varX, IntId(1), pr(eq(IntId(1)), varX));
  checkBothOrders(varX, DoubleId(1.5), pr(eq(DoubleId(1.5)), varX));
  checkBothOrders(varX, L("\"lit\""), pr(eq(LVE("\"lit\"", context)), varX));
  checkBothOrders(varX, I("<iri>"), pr(eq(LVE("<iri>", context)), varX));
  evalAndEqualityCheck(
      andSprqlExpr(sameTermSprql(varX, IntId(1)), gtSprql(varY, IntId(0))),
      pr(eq(IntId(1)), varX), pr(gt(IntId(0)), varY));
  evalAndEqualityCheck(
      andSprqlExpr(sameTermSprql(IntId(1), varX), gtSprql(varY, IntId(0))),
      pr(eq(IntId(1)), varX), pr(gt(IntId(0)), varY));

  // No variable, or no constant.
  checkBothOrders(IntId(1), IntId(2));
  checkBothOrders(varX, varY);
  evalAndEqualityCheck(sameTermSprql(varX, strSprql(varY)));
  evalAndEqualityCheck(sameTermSprql(strSprql(varY), varX));

  // The `=` prefilter drops all blocks for NaN, but `sameTerm(?x, NaN)` is true
  // for a NaN `?x`, thus no prefilter is used, because it would be wrong.
  checkBothOrders(varX, DoubleId(std::numeric_limits<double>::quiet_NaN()));

  // The complement of the `=` prefilter drops blocks that `!sameTerm` keeps
  // (e.g. a block that only contains `1.0` for `!sameTerm(?x, 1)`), thus no
  // prefilter is used, because it would be wrong.
  evalAndEqualityCheck(notSprqlExpr(sameTermSprql(varX, IntId(1))));
  evalAndEqualityCheck(notSprqlExpr(sameTermSprql(IntId(1), varX)));
  evalAndEqualityCheck(notSprqlExpr(orSprqlExpr(
      sameTermSprql(varX, IntId(1)), sameTermSprql(varX, IntId(2)))));
}

//______________________________________________________________________________
// For this test we expect that no PrefilterExpression is available.
TEST(GetPrefilterExpressionFromSparqlExpression,
     getEmptyPrefilterFromSparqlRelational) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  const Variable var = Variable{"?x"};
  const Iri iri = I("<Iri>");
  const Literal lit = L("\"lit\"");
  evalAndEqualityCheck(leSprql(var, var));
  evalAndEqualityCheck(neqSprql(IntId(10), DoubleId(23.3)));
  evalAndEqualityCheck(gtSprql(DoubleId(10), lit));
  evalAndEqualityCheck(ltSprql(VocabId(10), BoolId(10)));
  evalAndEqualityCheck(geSprql(lit, lit));
  evalAndEqualityCheck(eqSprql(iri, iri));
  evalAndEqualityCheck(orSprqlExpr(eqSprql(var, var), gtSprql(var, IntId(0))));
  evalAndEqualityCheck(orSprqlExpr(eqSprql(var, var), gtSprql(var, var)));
  evalAndEqualityCheck(andSprqlExpr(eqSprql(var, var), gtSprql(var, var)));
}

//______________________________________________________________________________
// For the following more complex SparqlExpression trees, we also expect an
// empty PrefilterExpression vector.
TEST(GetPrefilterExpressionFromSparqlExpression,
     getEmptyPrefilterForMoreComplexSparqlExpressions) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  const Variable varX = Variable{"?x"};
  const Variable varY = Variable{"?y"};
  const Variable varZ = Variable{"?z"};
  // ?x <= 10.00 OR ?y > 10
  evalAndEqualityCheck(
      orSprqlExpr(leSprql(DoubleId(10), varX), gtSprql(IntId(10), varY)));
  // ?x >= VocabId(23) OR ?z == VocabId(1)
  evalAndEqualityCheck(
      orSprqlExpr(geSprql(varX, VocabId(23)), eqSprql(varZ, VocabId(1))));
  // (?x < VocabId(10) OR ?z <= VocabId(4)) OR ?z != 5.00
  evalAndEqualityCheck(orSprqlExpr(
      orSprqlExpr(ltSprql(varX, VocabId(10)), leSprql(VocabId(4), varZ)),
      neqSprql(varZ, DoubleId(5))));
  // !(?z > 10.20 AND ?x < 0.001)
  // is equal to
  // ?z <= 10.20 OR ?x >= 0.001
  evalAndEqualityCheck(notSprqlExpr(andSprqlExpr(
      gtSprql(DoubleId(10.2), varZ), ltSprql(DoubleId(0.001), varX))));
  // !(?x > 10.20 AND ?z != VocabId(22))
  // is equal to
  // ?x <= 10.20 OR ?z == VocabId(22)
  evalAndEqualityCheck(notSprqlExpr(andSprqlExpr(gtSprql(DoubleId(10.2), varX),
                                                 neqSprql(VocabId(22), varZ))));
  // !(!((?x < VocabId(10) OR ?x <= VocabId(4)) OR ?z != 5.00))
  // is equal to
  // (?x < VocabId(10) OR ?x <= VocabId(4)) OR ?z != 5.00
  evalAndEqualityCheck(notSprqlExpr(notSprqlExpr(orSprqlExpr(
      orSprqlExpr(ltSprql(varX, VocabId(10)), leSprql(VocabId(4), varX)),
      neqSprql(varZ, DoubleId(5))))));
  // !(?x != 10 AND !(?y >= 10.00 OR ?z <= 10))
  // is equal to
  // ?x == 10 OR ?y >= 10.00 OR ?z <= 10
  evalAndEqualityCheck(notSprqlExpr(
      andSprqlExpr(neqSprql(varX, IntId(10)),
                   notSprqlExpr(orSprqlExpr(geSprql(varY, DoubleId(10.00)),
                                            leSprql(varZ, IntId(10)))))));
  // !((?x != 10 AND ?z != 10) AND (?y == 10 AND ?x >= 20))
  // is equal to
  //?x == 10 OR ?z == 10 OR ?y != 10 OR ?x < 20
  evalAndEqualityCheck(notSprqlExpr(andSprqlExpr(
      andSprqlExpr(neqSprql(varX, IntId(10)), neqSprql(varZ, IntId(10))),
      andSprqlExpr(eqSprql(varY, IntId(10)), geSprql(varX, DoubleId(20))))));
  // !(?z >= 40 AND (?z != 10.00 AND ?y != VocabId(1)))
  // is equal to
  // ?z <= 40 OR ?z == 10.00 OR ?y == VocabId(1)
  evalAndEqualityCheck(notSprqlExpr(andSprqlExpr(
      geSprql(varZ, IntId(40)), andSprqlExpr(neqSprql(varZ, DoubleId(10.00)),
                                             neqSprql(varY, VocabId(1))))));
  // ?z <= true OR !(?x == 10 AND ?y == 10)
  // is equal to
  // ?z <= true OR ?x != 10 OR ?y != 10
  evalAndEqualityCheck(
      orSprqlExpr(leSprql(varZ, BoolId(true)),
                  notSprqlExpr(andSprqlExpr(eqSprql(varX, IntId(10)),
                                            eqSprql(IntId(10), varY)))));
  // !(!(?z <= true OR !(?x == 10 AND ?y == 10)))
  // is equal to
  // ?z <= true OR ?x != 10 OR ?y != 10
  evalAndEqualityCheck(notSprqlExpr(notSprqlExpr(
      orSprqlExpr(leSprql(varZ, BoolId(true)),
                  notSprqlExpr(andSprqlExpr(eqSprql(varX, IntId(10)),
                                            eqSprql(IntId(10), varY)))))));
  // !(!(?x != 10 OR !(?y >= 10.00 AND ?z <= 10)))
  // is equal to
  // ?x != 10 OR ?y < 10.00 OR ?z > 10
  evalAndEqualityCheck(notSprqlExpr(notSprqlExpr(
      orSprqlExpr(neqSprql(varX, IntId(10)),
                  notSprqlExpr(andSprqlExpr(geSprql(varY, DoubleId(10.00)),
                                            leSprql(varZ, IntId(10))))))));
  // !(!(?x == VocabId(10) OR ?y >= 25) AND !(!(?z == true AND ?country ==
  // VocabId(20))))
  // is equal to
  // ?x == VocabId(10) OR ?y >= 25 OR ?z == true AND ?country == VocabId(20)
  evalAndEqualityCheck(notSprqlExpr(andSprqlExpr(
      notSprqlExpr(
          orSprqlExpr(eqSprql(varX, VocabId(10)), geSprql(varY, IntId(25)))),
      notSprqlExpr(notSprqlExpr(
          andSprqlExpr(eqSprql(varZ, BoolId(true)),
                       eqSprql(Variable{"?country"}, VocabId(20))))))));
}

// Test PrefixRegexExpression creation from STRSTARTS and REGEX.
//______________________________________________________________________________
TEST(GetPrefilterExpressionFromSparqlExpression,
     testGetPrefixRegexExpressionFromSparqlExprssions) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  const auto varX = Variable{"?x"};
  const auto varY = Variable{"?y"};
  evalAndEqualityCheck(strStartsSprql(varX, L("\"de\"")),
                       pr(prefixRegex(L("\"de\"")), varX));
  // A language tag of the pattern does not change the blocks to skip.
  evalAndEqualityCheck(strStartsSprql(varX, L("\"de\"@en")),
                       pr(prefixRegex(L("\"de\"")), varX));
  evalAndEqualityCheck(strStartsSprql(L("\"\""), varX));
  evalAndEqualityCheck(strStartsSprql(L("\"someRefStr\""), varX));
  // With the legacy order of the vocabulary, the prefilter of the regex `^` is
  // that of the empty prefix.
  {
    ad_utility::testing::TestIndexConfig config;
    config.vocabularyOrder = ad_utility::VocabularyOrder::Legacy;
    auto* legacyQec = ad_utility::testing::getQec(std::move(config));
    // NOTE: A binary without ICU builds every index with the codepoint order.
    const auto& context = legacyQec->getLocalVocabContext();
    if (context.hasLegacyVocabularyOrder()) {
      makeEvalAndEqualityCheck(context)(regexSparql(varX, L("\"^\"")),
                                        pr(prefixRegex(L("\"\"")), varX));
      makeEvalAndEqualityCheck(context)(
          regexSparql(strSprql(varX), L("\"^\"")));
    }
  }
  // The prefilter of a `REGEX` that is evaluated as a regex keeps the literals
  // that a split vocabulary keeps apart (their content can match).
  auto regexPrefix = [](const auto& prefix, bool caseInsensitive = false) {
    return prefixRegex(prefix, false, caseInsensitive, true);
  };
  evalAndEqualityCheck(regexSparql(varX, L("\"^prefix\"")),
                       pr(regexPrefix(L("\"prefix\"")), varX));
  // A prefix regex followed by other regex syntax still prefilters on the
  // guaranteed literal prefix (here `prefix`).
  evalAndEqualityCheck(regexSparql(varX, L("\"^prefix[0-9]\"")),
                       pr(regexPrefix(L("\"prefix\"")), varX));
  // A regex that is not anchored at the start, or that has a top-level
  // alternation, cannot be prefiltered.
  evalAndEqualityCheck(regexSparql(varX, L("\"prefix\"")));
  evalAndEqualityCheck(regexSparql(varX, L("\"^prefix|other\"")));
  // Constant flags are taken into account for the prefiltering. Flags that
  // don't affect the meaning of the prefix are simply ignored...
  evalAndEqualityCheck(regexSparqlWithFlags(varX, L("\"^prefix\""), L("\"\"")),
                       pr(regexPrefix(L("\"prefix\"")), varX));
  evalAndEqualityCheck(
      regexSparqlWithFlags(varX, L("\"^prefix\""), L("\"sU\"")),
      pr(regexPrefix(L("\"prefix\"")), varX));
  // ... whereas the `m` flag makes `^` match after every newline, so that a
  // prefilter would be unsound...
  evalAndEqualityCheck(
      regexSparqlWithFlags(varX, L("\"^prefix\""), L("\"m\"")));
  evalAndEqualityCheck(
      regexSparqlWithFlags(varX, L("\"^prefix\""), L("\"im\"")));
  // ... and the `i` flag is dropped before the prefix is derived (see
  // `getConstantRegexForPrefiltering`), so the prefix is the one of the regex
  // as written, including its case. The prefilter is marked as case-insensitive
  // and uses the ranges of the case variants of the prefix (see
  // `getPrefixCandidateRanges`).
  evalAndEqualityCheck(regexSparqlWithFlags(varX, L("\"^PreFix\""), L("\"i\"")),
                       pr(regexPrefix(L("\"PreFix\""), true), varX));
  evalAndEqualityCheck(
      regexSparqlWithFlags(varX, L("\"^prefix[0-9]\""), L("\"iU\"")),
      pr(regexPrefix(L("\"prefix\""), true), varX));
  // Flags that are not known at query planning time also disable the
  // prefiltering (invalid constant flags are rejected at construction time, see
  // `RegexExpression, invalidConstruction`).
  evalAndEqualityCheck(regexSparqlWithFlags(varX, L("\"^prefix\""), varY));
  // An expression on `STR(?var)` yields a prefilter that is marked
  // accordingly, since it not only has to match "Bob", but also "Bob"@en,
  // "Bob"^^<iri>, <Bob>, and so on (see `PrefixRegexExpression`).
  evalAndEqualityCheck(
      strStartsSprql(strSprql(varX), L("\"Bob\"")),
      pr(prefixRegex(L("\"Bob\""), false, false, true, true), varX));
  evalAndEqualityCheck(
      regexSparql(strSprql(varX), L("\"^Bob\"")),
      pr(prefixRegex(L("\"Bob\""), false, false, true, true), varX));
  // With the legacy order of the vocabulary (as here), there is no prefilter
  // if the range search and the regex have different prefixes (here `a{2}` and
  // `aa`).
  evalAndEqualityCheck(regexSparql(strSprql(varX), L("\"^a{2}\"")));
  evalAndEqualityCheck(strStartsSprql(strSprql(L("\"\"")), L("\"Bob\"")));
  // A negated `REGEX` with more than a prefix is not prefiltered at all. The
  // values in the range of the prefix that do not match the rest of the regex
  // satisfy the negated expression, so their blocks must not be dropped.
  evalAndEqualityCheck(notSprqlExpr(regexSparql(varX, L("\"^prefix[0-9]\""))));
  // With the codepoint order of the vocabulary (as here), the range of a
  // prefix contains exactly the values that start with it, so a negated
  // `STRSTARTS` and a negated `REGEX` that is just `^prefix` are prefiltered.
  auto negatedStrStarts = [&]() {
    return notSprqlExpr(strStartsSprql(varX, L("\"de\"")));
  };
  auto negatedPrefixRegex = [&]() {
    return notSprqlExpr(regexSparql(varX, L("\"^prefix\"")));
  };
  evalAndEqualityCheck(negatedStrStarts(),
                       pr(notExpr(prefixRegex(L("\"de\""))), varX));
  evalAndEqualityCheck(negatedPrefixRegex(),
                       pr(notExpr(regexPrefix(L("\"prefix\""))), varX));
  // NOTE: Do not rely on the same for the legacy order of the vocabulary.
  // There, both are prefiltered by the inexact range as it has always been
  // done (for the `REGEX` see `RegexExpression::legacyPrefixMatch_`).
  ad_utility::testing::TestIndexConfig legacyConfig;
  legacyConfig.vocabularyOrder = ad_utility::VocabularyOrder::Legacy;
  auto* legacyQec = ad_utility::testing::getQec(std::move(legacyConfig));
  auto legacyCheck =
      makeEvalAndEqualityCheck(legacyQec->getLocalVocabContext());
  legacyCheck(negatedStrStarts(), pr(notExpr(prefixRegex(L("\"de\""))), varX));
  legacyCheck(negatedPrefixRegex(),
              pr(notExpr(prefixRegex(L("\"prefix\""))), varX));
  // The dedicated `ql:prefix-match` function is prefiltered in the same way as
  // `STRSTARTS` (note that its argument is a plain prefix, not a regex), also
  // when negated.
  evalAndEqualityCheck(prefixMatchSparql(varX, L("\"prefix\"")),
                       pr(prefixRegex(L("\"prefix\"")), varX));
  evalAndEqualityCheck(notSprqlExpr(prefixMatchSparql(varX, L("\"prefix\""))),
                       pr(notExpr(prefixRegex(L("\"prefix\""))), varX));
  // The `ql:prefix-match` on `STR(?var)` is not prefiltered.
  evalAndEqualityCheck(prefixMatchSparql(strSprql(varX), L("\"Bob\"")));
  evalAndEqualityCheck(strStartsSprql(varX, IntId(33)));
  evalAndEqualityCheck(strStartsSprql(DoubleId(0.001), varY));
  evalAndEqualityCheck(strStartsSprql(varX, varY));
  evalAndEqualityCheck(strStartsSprql(VocabId(0), VocabId(10)));
}

// Test PrefilterExpression creation for SparqlExpression isDatatype, where
// Datatype is Literal, Iri, Numeric, Blank or GeoPoint.
//______________________________________________________________________________
TEST(GetPrefilterExpressionFromSparqlExpression,
     getPrefilterExprForIsDatatypeExpr) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  const auto varX = Variable{"?x"};
  // The following cases should return a <Prefilter, Variable> pair.
  evalAndEqualityCheck(isIriSprql(varX), pr(isIri(), varX));
  evalAndEqualityCheck(isLiteralSprql(varX), pr(isLit(), varX));
  evalAndEqualityCheck(isNumericSprql(varX), pr(isNum(), varX));
  evalAndEqualityCheck(isBlankSprql(varX), pr(isBlank(), varX));
  evalAndEqualityCheck(isGeoPointSprql(varX), pr(isGeoPoint(), varX));

  // For the cases below, no prefilter procedure should be available given that
  // the filter reference isn't a Variable.
  evalAndEqualityCheck(isLiteralSprql(VocabId(0)));
  evalAndEqualityCheck(isIriSprql(BlankNodeId(10)));
  evalAndEqualityCheck(isBlankSprql(DoubleId(33.1)));
  evalAndEqualityCheck(isNumericSprql((IntId(-0.01))));
  evalAndEqualityCheck(isGeoPointSprql(VocabId(5)));
}

// Test PrefilterExpression creation for SparqlExpression InExpression
//______________________________________________________________________________
TEST(GetPrefilterExpressionFromSparqlExpression, getPrefilterExprIsIn) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  const auto varX = Variable{"?x"};
  evalAndEqualityCheck(inSprqlExpr(varX, IntId(0), VocabId(10)),
                       pr(inExpr({IntId(0), VocabId(10)}), varX));
  evalAndEqualityCheck(notSprqlExpr(inSprqlExpr(varX, IntId(0), VocabId(10))),
                       pr(notExpr(inExpr({IntId(0), VocabId(10)})), varX));
  evalAndEqualityCheck(inSprqlExpr(L("\"Bob\""), IntId(5), DoubleId(10)));
  evalAndEqualityCheck(inSprqlExpr(varX, IntId(5), DoubleId(10), varX));
  evalAndEqualityCheck(inSprqlExpr(varX, gtSprql(varX, IntId(10)), IntId(33)));
}

//______________________________________________________________________________
// Test PrefilterExpression creation for the expression: `YEAR(?var) op INT`.
TEST(GetPrefilterExpressionFromSparqlExpression, tryGetPrefilterExprForDate) {
  auto* qec = ad_utility::testing::getQec();
  auto evalAndEqualityCheck =
      makeEvalAndEqualityCheck(qec->getLocalVocabContext());
  const auto var = Variable{"?x"};
  // Retrieve the `ValueId` for the pre-filter reference `Date` created with the
  // provided `expectedYear` value.
  const auto getDateId = [](const int expectedYear) {
    return Id::makeFromDate(DateYearOrDuration(Date(expectedYear, 0, 0)));
  };

  // Test SparqlExpression for which we expect a PrefilterExpression.
  evalAndEqualityCheck(gtSprql(yearSprqlExpr(var), IntId(2000)),
                       pr(ge(getDateId(2001)), var));
  evalAndEqualityCheck(geSprql(yearSprqlExpr(var), IntId(0)),
                       pr(ge(getDateId(0)), var));
  evalAndEqualityCheck(ltSprql(yearSprqlExpr(var), IntId(-10)),
                       pr(lt(getDateId(-10)), var));
  evalAndEqualityCheck(leSprql(yearSprqlExpr(var), IntId(-2025)),
                       pr(lt(getDateId(-2024)), var));
  evalAndEqualityCheck(eqSprql(yearSprqlExpr(var), IntId(0)),
                       pr(andExpr(lt(getDateId(1)), ge(getDateId(0))), var));
  evalAndEqualityCheck(
      neqSprql(yearSprqlExpr(var), IntId(2030)),
      pr(orExpr(lt(getDateId(2030)), ge(getDateId(2031))), var));
  evalAndEqualityCheck(eqSprql(IntId(0), yearSprqlExpr(var)),
                       pr(andExpr(lt(getDateId(1)), ge(getDateId(0))), var));
  evalAndEqualityCheck(neqSprql(IntId(0), yearSprqlExpr(var)),
                       pr(orExpr(lt(getDateId(0)), ge(getDateId(1))), var));
  evalAndEqualityCheck(leSprql(IntId(-20), yearSprqlExpr(var)),
                       pr(ge(getDateId(-20)), var));
  evalAndEqualityCheck(gtSprql(IntId(2000), yearSprqlExpr(var)),
                       pr(lt(getDateId(2000)), var));

  // For the following expression no pre-filter should be available.
  evalAndEqualityCheck(
      eqSprql(yearSprqlExpr(ltSprql(var, IntId(2025))), IntId(2025)));

  // For non-numeric values, return an empty prefilter range (achieved using an
  // empty `IsInExpression`).
  std::array<absl::FunctionRef<std::unique_ptr<SparqlExpression>(VariantArgs,
                                                                 VariantArgs)>,
             6>
      expressionTypes{eqSprql, neqSprql, gtSprql, geSprql, ltSprql, leSprql};
  for (const auto& makeExpression : expressionTypes) {
    evalAndEqualityCheck(makeExpression(yearSprqlExpr(var), I("<iri>")),
                         pr(inExpr({}), var));
    evalAndEqualityCheck(makeExpression(yearSprqlExpr(var), L("\"lit value\"")),
                         pr(inExpr({}), var));
    evalAndEqualityCheck(
        makeExpression(yearSprqlExpr(var), Id::makeFromBool(false)),
        pr(inExpr({}), var));
    evalAndEqualityCheck(
        makeExpression(yearSprqlExpr(var), Id::makeUndefined()),
        pr(inExpr({}), var));
  }
  // For Double reference values, the bounds are derived from ⌊year⌋ and ⌈year⌉.
  evalAndEqualityCheck(gtSprql(yearSprqlExpr(var), DoubleId(2000.7)),
                       pr(ge(getDateId(2001)), var));
  evalAndEqualityCheck(geSprql(yearSprqlExpr(var), DoubleId(2000.7)),
                       pr(ge(getDateId(2001)), var));
  evalAndEqualityCheck(ltSprql(yearSprqlExpr(var), DoubleId(-10.3)),
                       pr(lt(getDateId(-10)), var));
  evalAndEqualityCheck(leSprql(yearSprqlExpr(var), DoubleId(-10.3)),
                       pr(lt(getDateId(-10)), var));
  // For non-integer `EQ` reference values, the  range is empty.
  evalAndEqualityCheck(
      eqSprql(yearSprqlExpr(var), DoubleId(1999.5)),
      pr(andExpr(lt(getDateId(2000)), ge(getDateId(2000))), var));
  // For non-integer `NE` reference values, the prefilter is the complement
  // of an empty range and thus matches every `YEAR`.
  evalAndEqualityCheck(
      neqSprql(yearSprqlExpr(var), DoubleId(2030.4)),
      pr(orExpr(lt(getDateId(2031)), ge(getDateId(2031))), var));
  evalAndEqualityCheck(
      neqSprql(yearSprqlExpr(var), DoubleId(1970.4)),
      pr(orExpr(lt(getDateId(1971)), ge(getDateId(1971))), var));
  evalAndEqualityCheck(neqSprql(yearSprqlExpr(var), DoubleId(-10.3)),
                       pr(orExpr(lt(getDateId(-10)), ge(getDateId(-10))), var));
  evalAndEqualityCheck(
      neqSprql(DoubleId(2030.4), yearSprqlExpr(var)),
      pr(orExpr(lt(getDateId(2031)), ge(getDateId(2031))), var));
  // For integer-valued doubles, `EQ` and `NE` behave exactly like the
  // corresponding `Int` cases.
  evalAndEqualityCheck(
      eqSprql(yearSprqlExpr(var), DoubleId(2000.0)),
      pr(andExpr(lt(getDateId(2001)), ge(getDateId(2000))), var));
  evalAndEqualityCheck(
      neqSprql(yearSprqlExpr(var), DoubleId(2030.0)),
      pr(orExpr(lt(getDateId(2030)), ge(getDateId(2031))), var));
}

// Test that the conditions required for a correct merge of child
// PrefilterExpressions are properly checked during the PrefilterExpression
// construction procedure. This check is applied in the SparqlExpression (for
// NOT, AND and OR) counter-expressions, while constructing their corresponding
// PrefilterExpression.
//______________________________________________________________________________
TEST(GetPrefilterExpressionFromSparqlExpression,
     checkPropertiesForPrefilterConstruction) {
  namespace pd = prefilterExpressions::detail;
  const Variable varX = Variable{"?x"};
  const Variable varY = Variable{"?y"};
  const Variable varZ = Variable{"?z"};
  const Variable varW = Variable{"?w"};
  std::vector<PrefilterExprVariablePair> vec{};
  vec.push_back(pr(andExpr(lt(IntId(5)), gt(DoubleId(-0.01))), varX));
  vec.push_back(pr(gt(VocabId(0)), varY));
  EXPECT_NO_THROW(pd::checkPropertiesForPrefilterConstruction(vec));
  vec.push_back(pr(eq(VocabId(33)), varZ));
  EXPECT_NO_THROW(pd::checkPropertiesForPrefilterConstruction(vec));
  // Add a pair <PrefilterExpression, Variable> with duplicate Variable.
  vec.push_back(pr(gt(VocabId(0)), varZ));
  AD_EXPECT_THROW_WITH_MESSAGE(
      pd::checkPropertiesForPrefilterConstruction(vec),
      ::testing::HasSubstr("For each relevant Variable must exist exactly "
                           "one <PrefilterExpression, Variable> pair."));
  // Remove the last two pairs and add a pair <PrefilterExpression, Variable>
  // which violates the order on Variable(s).
  vec.pop_back();
  vec.pop_back();
  vec.push_back(pr(eq(VocabId(0)), varW));
  AD_EXPECT_THROW_WITH_MESSAGE(
      pd::checkPropertiesForPrefilterConstruction(vec),
      ::testing::HasSubstr(
          "The vector must contain the <PrefilterExpression, Variable> "
          "pairs in sorted order w.r.t. Variable value."));
}

//______________________________________________________________________________
// Test helper `getLiteralFromLiteralExpression` from LiteralExpression.h
TEST(GetPrefilterExpressionFromSparqlExpression,
     getLiteralFromStringLiteralExpression) {
  using namespace sparqlExpression;
  ASSERT_TRUE(
      sparqlExpression::detail::getLiteralFromLiteralExpression(
          std::make_unique<StringLiteralExpression>(L("\"hello\"")).get())
          .has_value());
  ASSERT_FALSE(sparqlExpression::detail::getLiteralFromLiteralExpression(
                   std::make_unique<IriExpression>(I("<iri>")).get())
                   .has_value());
}
