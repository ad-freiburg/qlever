// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_PARSER_SPARQLNESTINGLIMITLISTENER_H
#define QLEVER_SRC_PARSER_SPARQLNESTINGLIMITLISTENER_H

#include <absl/strings/str_cat.h>

#include "global/RuntimeParameters.h"
#include "sparqlParser/generated/SparqlAutomaticParser.h"
#include "util/ParseException.h"
#include "util/antlr/GenerateAntlrExceptionMetadata.h"

namespace sparqlParserHelpers {

// A parse listener that limits the recursion depth of the ANTLR parser, and
// thereby of every later stage that recurses over the parse tree. The parser
// and the `SparqlQleverVisitor` are recursive, so without a limit a deeply
// nested query overflows the stack of the thread and crashes the process.
// When a limit is exceeded, an `InvalidSparqlQueryException` is thrown from
// inside the parse.
//
// There are two kinds of recursion in the grammar:
//
// 1. Nested constructs, namely group graph patterns, expressions, property
// paths, blank node property lists, collections, annotation blocks, reified
// triples, and triple terms. Every recursive cycle of the grammar, except
// those from 2, passes through one of the rules counted in `isNestingRule`,
// so limiting their common depth to the value of the runtime parameter
// `sparql-max-nesting-depth` limits the depth of the parse tree.
//
// 2. The right-recursive list rules `triplesBlock` and `constructTriples`,
// where each triple adds one level. Their depth is limited to the value of the
// runtime parameter `sparql-max-triples-per-block`.
class NestingLimitListener : public antlr4::tree::ParseTreeListener {
 private:
  size_t nestingDepth_ = 0;
  size_t listDepth_ = 0;
  // The two limits, read once for each parse (`enterEveryRule` is called for
  // every node of the parse tree).
  size_t maxNestingDepth_ =
      getRuntimeParameter<&RuntimeParameters::sparqlMaxNestingDepth_>();
  size_t maxListDepth_ =
      getRuntimeParameter<&RuntimeParameters::sparqlMaxTriplesPerBlock_>();

  using P = SparqlAutomaticParser;

  static bool isNestingRule(size_t ruleIndex) {
    switch (ruleIndex) {
      case P::RuleGroupGraphPattern:
      case P::RuleExpression:
      case P::RulePath:
      case P::RuleTriplesNode:
      case P::RuleTriplesNodePath:
      case P::RuleAnnotationBlock:
      case P::RuleAnnotationBlockPath:
      case P::RuleReifiedTriple:
      case P::RuleTripleTerm:
      case P::RuleTripleTermData:
      case P::RuleExprTripleTerm:
        return true;
      default:
        return false;
    }
  }

  static bool isListRule(size_t ruleIndex) {
    return ruleIndex == P::RuleTriplesBlock ||
           ruleIndex == P::RuleConstructTriples;
  }

  [[noreturn]] static void reportError(const antlr4::ParserRuleContext* ctx,
                                       const std::string& message) {
    throw InvalidSparqlQueryException{
        message,
        ad_utility::antlr_utility::generateAntlrExceptionMetadata(ctx)};
  }

 public:
  void enterEveryRule(antlr4::ParserRuleContext* ctx) override {
    auto ruleIndex = ctx->getRuleIndex();
    if (isNestingRule(ruleIndex)) {
      if (++nestingDepth_ > maxNestingDepth_) {
        reportError(
            ctx, absl::StrCat("The nesting of group graph patterns, "
                              "expressions, property paths, blank node "
                              "property lists, collections, and triple terms "
                              "is deeper than the maximum of ",
                              maxNestingDepth_,
                              " levels. The maximum can be changed with the "
                              "runtime parameter `sparql-max-nesting-depth`"));
      }
    } else if (isListRule(ruleIndex)) {
      if (++listDepth_ > maxListDepth_) {
        reportError(ctx,
                    absl::StrCat("A block of triples without a FILTER, BIND, "
                                 "or other pattern in between has more than "
                                 "the maximum of ",
                                 maxListDepth_,
                                 " subjects (triples separated by `.`). The "
                                 "maximum can be changed with the runtime "
                                 "parameter `sparql-max-triples-per-block`"));
      }
    }
  }

  // NOTE: The parser calls this function also when it leaves a rule because
  // of an exception, so the counters are correct in that case, too.
  void exitEveryRule(antlr4::ParserRuleContext* ctx) override {
    auto ruleIndex = ctx->getRuleIndex();
    if (isNestingRule(ruleIndex)) {
      --nestingDepth_;
    } else if (isListRule(ruleIndex)) {
      --listDepth_;
    }
  }

  void visitTerminal(antlr4::tree::TerminalNode*) override {}
  void visitErrorNode(antlr4::tree::ErrorNode*) override {}
};
}  // namespace sparqlParserHelpers

#endif  // QLEVER_SRC_PARSER_SPARQLNESTINGLIMITLISTENER_H
