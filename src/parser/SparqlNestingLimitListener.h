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
// When the limit is exceeded, an `InvalidSparqlQueryException` is thrown from
// inside the parse.
//
// NOTE: The recursion of the grammar comes from the nested constructs, namely
// group graph patterns, expressions, property paths, blank node property
// lists, collections, annotation blocks, reified triples, and triple terms.
// Every recursive cycle of the grammar passes through one of the rules counted
// in `isNestingRule`, so limiting their common depth to the value of the
// runtime parameter `sparql-max-nesting-depth` limits the depth of the parse
// tree.
class NestingLimitListener : public antlr4::tree::ParseTreeListener {
 private:
  size_t nestingDepth_ = 0;
  // The limit, read once for each parse (`enterEveryRule` is called for every
  // node of the parse tree).
  size_t maxNestingDepth_ =
      getRuntimeParameter<&RuntimeParameters::sparqlMaxNestingDepth_>();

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

  [[noreturn]] static void reportError(const antlr4::ParserRuleContext* ctx,
                                       const std::string& message) {
    throw InvalidSparqlQueryException{
        message,
        ad_utility::antlr_utility::generateAntlrExceptionMetadata(ctx)};
  }

 public:
  void enterEveryRule(antlr4::ParserRuleContext* ctx) override {
    if (isNestingRule(ctx->getRuleIndex()) &&
        ++nestingDepth_ > maxNestingDepth_) {
      reportError(ctx,
                  absl::StrCat("The nesting of group graph patterns, "
                               "expressions, property paths, blank node "
                               "property lists, collections, and triple terms "
                               "is deeper than the maximum of ",
                               maxNestingDepth_,
                               " levels. The maximum can be changed with the "
                               "runtime parameter `sparql-max-nesting-depth`"));
    }
  }

  // NOTE: The parser calls this function also when it leaves a rule because
  // of an exception, so the counter is correct in that case, too.
  void exitEveryRule(antlr4::ParserRuleContext* ctx) override {
    if (isNestingRule(ctx->getRuleIndex())) {
      --nestingDepth_;
    }
  }

  void visitTerminal(antlr4::tree::TerminalNode*) override {}
  void visitErrorNode(antlr4::tree::ErrorNode*) override {}
};
}  // namespace sparqlParserHelpers

#endif  // QLEVER_SRC_PARSER_SPARQLNESTINGLIMITLISTENER_H
