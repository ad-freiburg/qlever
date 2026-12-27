// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_PARSER_SPARQLNESTINGLIMITPARSER_H
#define QLEVER_SRC_PARSER_SPARQLNESTINGLIMITPARSER_H

#include <absl/strings/str_cat.h>

#include "global/RuntimeParameters.h"
#include "sparqlParser/generated/SparqlAutomaticParser.h"
#include "util/ParseException.h"
#include "util/antlr/GenerateAntlrExceptionMetadata.h"

namespace sparqlParserHelpers {

// The ANTLR parser for SPARQL with a limit on its recursion depth, and thereby
// on the recursion depth of every later stage that recurses over the parse
// tree. The parser and the `SparqlQleverVisitor` are recursive, so without a
// limit a deeply nested query overflows the stack of the thread and crashes
// the process. When the limit is exceeded, an `InvalidSparqlQueryException` is
// thrown from inside the parse.
//
// NOTE 1: The recursion of the grammar comes from the nested constructs,
// namely group graph patterns, expressions, property paths, blank node
// property lists, collections, annotation blocks, reified triples, and triple
// terms. Every recursive cycle of the grammar passes through one of the rules
// counted in `isNestingRule`, so limiting their common depth to the value of
// the runtime parameter `sparql-max-nesting-depth` limits the depth of the
// parse tree.
//
// NOTE 2: This is a subclass of the parser and not a parse listener, which
// would be the obvious way to count the depth. As soon as a parse listener is
// registered, ANTLR makes several virtual calls and a `dynamic_cast` for each
// rule that is entered or left and one call for each token, which made the
// parsing of large updates about 10 % slower. The subclass costs one virtual
// call for each rule that is entered.
class NestingLimitParser : public SparqlAutomaticParser {
 private:
  // The limit, read once for each parse (`enterRule` is called for every node
  // of the parse tree).
  size_t maxNestingDepth_ =
      getRuntimeParameter<&RuntimeParameters::sparqlMaxNestingDepth_>();

  static bool isNestingRule(size_t ruleIndex) {
    switch (ruleIndex) {
      case RuleGroupGraphPattern:
      case RuleExpression:
      case RulePath:
      case RuleTriplesNode:
      case RuleTriplesNodePath:
      case RuleAnnotationBlock:
      case RuleAnnotationBlockPath:
      case RuleReifiedTriple:
      case RuleTripleTerm:
      case RuleTripleTermData:
      case RuleExprTripleTerm:
        return true;
      default:
        return false;
    }
  }

 public:
  using SparqlAutomaticParser::SparqlAutomaticParser;

  // When a nesting rule is entered, count the nesting rules on the path from
  // its context to the root of the parse tree, and throw an exception if there
  // are more than the limit.
  //
  // NOTE: The depth cannot be maintained with a counter because the
  // counterpart `exitRule` is not virtual in ANTLR. The path is only walked
  // for the nesting rules, and it has at most about ten contexts for each
  // level of nesting, so its length is at most a small multiple of the limit.
  void enterRule(antlr4::ParserRuleContext* ctx, size_t state,
                 size_t ruleIndex) override {
    SparqlAutomaticParser::enterRule(ctx, state, ruleIndex);
    if (!isNestingRule(ruleIndex)) {
      return;
    }
    size_t nestingDepth = 1;
    for (auto* ancestor = ctx->parent; ancestor != nullptr;
         ancestor = ancestor->parent) {
      if (isNestingRule(antlrcpp::downCast<antlr4::RuleContext*>(ancestor)
                            ->getRuleIndex())) {
        ++nestingDepth;
      }
    }
    if (nestingDepth > maxNestingDepth_) {
      throw InvalidSparqlQueryException{
          absl::StrCat("The nesting of group graph patterns, expressions, "
                       "property paths, blank node property lists, "
                       "collections, and triple terms is deeper than the "
                       "maximum of ",
                       maxNestingDepth_,
                       " levels. The maximum can be changed with the runtime "
                       "parameter `sparql-max-nesting-depth`"),
          ad_utility::antlr_utility::generateAntlrExceptionMetadata(ctx)};
    }
  }
};
}  // namespace sparqlParserHelpers

#endif  // QLEVER_SRC_PARSER_SPARQLNESTINGLIMITPARSER_H
