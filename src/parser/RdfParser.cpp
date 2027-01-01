// Copyright 2018 - 2026 The QLever Authors, in particular:
//
// 2024 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2018 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "parser/RdfParser.h"

#include <absl/cleanup/cleanup.h>
#include <absl/functional/bind_front.h>
#include <absl/strings/charconv.h>

#include <cstring>
#include <ctre-unicode.hpp>
#include <exception>
#include <optional>
#include <utility>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/algorithm.h"
#include "engine/CallFixedSize.h"
#include "global/Constants.h"
#include "index/InputFileSpecification.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "parser/Tokenizer.h"
#include "parser/TokenizerCtre.h"
#include "rdfTypes/GeoPoint.h"
#include "rdfTypes/RdfEscaping.h"
#include "util/DateYearDuration.h"
#include "util/ExceptionHandling.h"
#include "util/StringUtils.h"

namespace {
// CTRE regex patterns, defined as variables for C++17 compatibility. They are
// written reversed because they are matched against the reversed input.
constexpr ctll::fixed_string newlineRegex = R"([\r\n]+)";
constexpr ctll::fixed_string statementEndRegex = R"([\r\n]+[\t ]*\.)";

// The position of a match in the original (that is, not reversed) input.
struct MatchPositions {
  size_t begin_;
  size_t end_;
};

// Run `search` against the reversed `sv`, and return the positions of the
// rightmost match, or `std::nullopt` if there is no match.
template <typename Search>
std::optional<MatchPositions> findLastMatch(const Search& search,
                                            std::string_view sv) {
  auto match = search(sv.rbegin(), sv.rend());
  if (!match) {
    return std::nullopt;
  }
  // The match is reversed, so its end is its beginning in `sv` and vice versa.
  return MatchPositions{static_cast<size_t>(match.end().base() - sv.begin()),
                        static_cast<size_t>(match.begin().base() - sv.begin())};
}

// Check whether the dot that directly follows `lineUpToDot` (the part of its
// line that precedes it) is commented out. The line is scanned from its
// beginning, because a `#` inside an IRI (like `<http://example.org#thing>`) or
// inside a literal doesn't start a comment.
// A `"""` or `'''` literal that is confined to a single line usually also
// works, although the scan doesn't know those delimiters: six quotes toggle the
// state an even number of times, so a `#` between them is ignored. This fails
// only if the literal contains an unpaired quote of its own kind, like
// `'''it's # x'''`, and then the block merely ends at an earlier statement.
// The parallel parser rejects such literals anyway (see
// `TurtleParser::stringParseImpl`), but only when it parses them, which is
// after the split, so splitting correctly here preserves that clear error
// message.
bool dotIsCommentedOut(std::string_view lineUpToDot) {
  // Whether the scan is currently inside an IRI or a literal, in which a `#`
  // doesn't start a comment.
  enum class State { Default, Iri, Literal };
  using enum State;
  auto state = Default;
  // The character that will close the current literal, either `"` or `'`.
  char quote = '\0';
  // Whether the previous character was a backslash, which makes this character
  // part of an escape sequence, for example the `\#` in `ex:foo\#bar`.
  bool escaped = false;
  for (char c : lineUpToDot) {
    if (std::exchange(escaped, false)) {
      continue;
    }
    switch (state) {
      case Default:
        if (c == '#') {
          // The rest of the line, including the dot, is a comment.
          return true;
        } else if (c == '\\') {
          escaped = true;
        } else if (c == '<') {
          state = Iri;
        } else if (c == '"' || c == '\'') {
          state = Literal;
          quote = c;
        }
        break;
      case Iri:
        // An IRI may contain a `#`, but neither a `>` nor a line break, and it
        // has no escape sequences that could hide the closing `>`.
        if (c == '>') {
          state = Default;
        }
        break;
      case Literal:
        // A literal may contain a `#` and a `<`, and a `\"` or `\\` doesn't
        // close it.
        if (c == '\\') {
          escaped = true;
        } else if (c == quote) {
          state = Default;
        }
        break;
    }
  }
  // Either no `#` was found, or the line ends inside an IRI or a literal, which
  // means that the input is broken or contains a multiline literal. Both are
  // left to the parser, which reports them much better than this function
  // could.
  return false;
}
}  // namespace

namespace detail {
// _____________________________________________________________________________
std::optional<size_t> findEndOfLastNewline(std::string_view input) {
  auto match = findLastMatch(ctre::search<newlineRegex>, input);
  return match.has_value() ? std::optional{match.value().end_} : std::nullopt;
}

// _____________________________________________________________________________
std::optional<size_t> findEndOfLastStatement(std::string_view input) {
  std::string_view remaining = input;
  while (auto match =
             findLastMatch(ctre::search<statementEndRegex>, remaining)) {
    // The beginning of the line that contains the dot. The beginning of the
    // input counts as the beginning of a line, see the header.
    size_t lineStart = remaining.find_last_of("\r\n", match.value().begin_);
    lineStart = lineStart == std::string_view::npos ? 0 : lineStart + 1;
    if (!dotIsCommentedOut(
            remaining.substr(lineStart, match.value().begin_ - lineStart))) {
      return match.value().end_;
    }
    // The dot is commented out, so continue the search before that line. There
    // can be at most one match per line, because a match ends with a line
    // break.
    remaining = remaining.substr(0, lineStart);
  }
  return std::nullopt;
}
}  // namespace detail

// _____________________________________________________________________________
template <class Tokenizer_T>
void TurtleParser<Tokenizer_T>::clear() {
  lastParseResult_ = TripleComponent{};
  lastToken_.clear();

  activeSubject_ = TripleComponent::Iri::fromIriref("<>");
  activePredicate_ = TripleComponent::Iri::fromIriref("<>");
  activePrefix_.clear();

  header_ = {};

  tok_.reset(nullptr, 0);
  triples_.clear();
  numBlankNodes_ = 0;
  tripleTermDepth_ = 0;
  isParserExhausted_ = false;
}

// _____________________________________________________________________________
template <class T>
bool TurtleParser<T>::statement() {
  tok_.skipWhitespaceAndComments();
  return directive() || (triples() && skip<TurtleTokenId::Dot>());
}

// _____________________________________________________________________________
template <class Tokenizer_T>
void TurtleParser<Tokenizer_T>::raise(std::string_view error_message) const {
  auto d = tok_.view();
  std::stringstream errorMessage;
  errorMessage << "Parse error";
  // An index build parses many inputs at the same time, so the byte position
  // alone is useless unless the input is named. Parsers without a name (for
  // example the `RdfStringParser` for a single term of a SPARQL query) keep the
  // shorter message.
  if (!inputName().empty()) {
    errorMessage << " in \"" << inputName() << '"';
  }
  errorMessage << " at byte position " << getParsePosition() << ": "
               << error_message << '\n';
  if (!d.empty()) {
    size_t num_bytes = 500;
    auto s = std::min(size_t(num_bytes), size_t(d.size()));
    errorMessage << "The next " << num_bytes << " bytes are:\n"
                 << std::string_view(d.data(), s) << '\n';
  }
  throw ParseException{std::move(errorMessage).str()};
}

// _____________________________________________________________________________
template <class Tokenizer_T>
void TurtleParser<Tokenizer_T>::raiseOrIgnoreTriple(
    std::string_view errorMessage) {
  if (settings().invalidLiteralsAreSkipped_) {
    currentTripleIgnoredBecauseOfInvalidLiteral_ = true;
  } else {
    raise(errorMessage);
  }
}

// ______________________________________________________________
template <class T>
bool TurtleParser<T>::directive() {
  return prefixID() || base() || sparqlPrefix() || sparqlBase();
}

// ________________________________________________________________
template <class T>
bool TurtleParser<T>::prefixID() {
  if (skip<TurtleTokenId::TurtlePrefix>()) {
    if (check(pnameNS()) && check(iriref()) &&
        check(skip<TurtleTokenId::Dot>())) {
      // strip  the angled brackes <bla> -> bla
      setPrefixOrThrow(activePrefix_, lastParseResult_.getIri());
      return true;
    } else {
      raise("Parsing @prefix definition failed");
    }
  } else {
    return false;
  }
}

// ________________________________________________________________
template <class T>
bool TurtleParser<T>::base() {
  if (skip<TurtleTokenId::TurtleBase>()) {
    if (iriref() && check(skip<TurtleTokenId::Dot>())) {
      setBaseIriOrThrow(lastParseResult_.getIri());
      return true;
    } else {
      raise("Parsing @base definition failed");
    }
  } else {
    return false;
  }
}

// ________________________________________________________________
template <class T>
bool TurtleParser<T>::sparqlPrefix() {
  if (skip<TurtleTokenId::SparqlPrefix>()) {
    if (pnameNS() && iriref()) {
      setPrefixOrThrow(activePrefix_, lastParseResult_.getIri());
      return true;
    } else {
      raise("Parsing PREFIX definition failed");
    }
  } else {
    return false;
  }
}

// ________________________________________________________________
template <class T>
bool TurtleParser<T>::sparqlBase() {
  if (skip<TurtleTokenId::SparqlBase>()) {
    if (iriref()) {
      setBaseIriOrThrow(lastParseResult_.getIri());
      return true;
    } else {
      raise("Parsing BASE definition failed");
    }
  } else {
    return false;
  }
}

// ________________________________________________
template <class T>
bool TurtleParser<T>::triples() {
  if (subject()) {
    if (predicateObjectList()) {
      return true;
    } else {
      raise("Parsing predicate or object failed");
    }
  } else {
    if (blankNodePropertyList()) {
      activeSubject_ = lastParseResult_;
      predicateObjectList();
      return true;
    } else {
      // TODO: do we need to throw here
      return false;
    }
  }
}

// __________________________________________________
template <class T>
bool TurtleParser<T>::predicateObjectList() {
  if (verb() && check(objectList())) {
    while (skip<TurtleTokenId::Semicolon>()) {
      if (verb() && check(objectList())) {
        continue;
      }
    }
    return true;
  } else {
    return false;
  }
}

// _____________________________________________________
template <class T>
bool TurtleParser<T>::objectList() {
  if (object()) {
    while (skip<TurtleTokenId::Comma>() && check(object())) {
    }
    return true;
  } else {
    return false;
  }
}

// ______________________________________________________
template <class T>
bool TurtleParser<T>::verb() {
  if (!verbImpl()) {
    return false;
  }
  activePredicate_ = lastParseResult_;
  return true;
}

// ____________________________________________________________________
template <class T>
bool TurtleParser<T>::verbImpl() {
  rejectTripleTermInNonObjectPosition();
  return iri() || predicateSpecialA();
}

// ___________________________________________________________________
template <class T>
bool TurtleParser<T>::predicateSpecialA() {
  if (parseTerminal<TurtleTokenId::A>()) {
    lastParseResult_ = TripleComponent::Iri::fromIriref(
        "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>");
    return true;
  } else {
    return false;
  }
}

// ____________________________________________________________________
template <class T>
void TurtleParser<T>::rejectTripleTermInNonObjectPosition() {
  tok_.skipWhitespaceAndComments();
  if (ql::starts_with(tok_.view(), "<<")) {
    raise("Triple terms are only allowed as the object of a triple or quad");
  }
}

// ____________________________________________________________________
template <class T>
bool TurtleParser<T>::subject() {
  rejectTripleTermInNonObjectPosition();
  if (blankNode() || iri() || collection()) {
    activeSubject_ = lastParseResult_;
    return true;
  } else {
    return false;
  }
}

// ____________________________________________________________________
template <class T>
bool TurtleParser<T>::predicate() {
  rejectTripleTermInNonObjectPosition();
  if (iri()) {
    activePredicate_ = lastParseResult_;
    return true;
  } else {
    return false;
  }
}

// ____________________________________________________________________
template <class T>
bool TurtleParser<T>::ttSubject(TripleTermSyntax syntax) {
  rejectTripleTermInNonObjectPosition();
  return syntax == TripleTermSyntax::NQuads ? (blankNodeLabel() || iriref())
                                            : (blankNode() || iri());
}

// ____________________________________________________________________
template <class T>
bool TurtleParser<T>::ttObject(TripleTermSyntax syntax) {
  return tripleTerm(syntax) ||
         (syntax == TripleTermSyntax::NQuads
              ? (blankNodeLabel() || rdfLiteralImpl(false) || iriref())
              : (blankNode() || literal() || iri()));
}

// ____________________________________________________________________
template <class T>
bool TurtleParser<T>::tripleTerm(TripleTermSyntax syntax) {
  tok_.skipWhitespaceAndComments();
  if (!ql::starts_with(tok_.view(), "<<")) {
    return false;
  }
  if (!ql::starts_with(tok_.view(), "<<(")) {
    raise(
        "Expected <<( for a triple term; reification shorthand "
        "such as << <s> <p> <o> >> is not supported");
  }
  // Bound recursion to avoid exhausting the stack on deeply nested input.
  if (tripleTermDepth_ >= MAX_TRIPLE_TERM_NESTING_DEPTH) {
    raise(absl::StrCat("Triple-term nesting exceeds the supported limit of ",
                       MAX_TRIPLE_TERM_NESTING_DEPTH));
  }
  ++tripleTermDepth_;
  absl::Cleanup restoreDepth = [this] { --tripleTermDepth_; };
  tok_.remove_prefix(3);
  if (!ttSubject(syntax)) {
    raise("Expected an IRI or blank node as triple-term subject");
  }
  auto subject = std::move(lastParseResult_);
  rejectTripleTermInNonObjectPosition();
  if (!(syntax == TripleTermSyntax::NQuads ? iriref() : verbImpl())) {
    raise("Expected an IRI as triple-term predicate");
  }
  auto predicate = std::move(lastParseResult_);
  if (!ttObject(syntax)) {
    raise(
        "Expected an IRI, blank node, literal, or triple term as triple-term "
        "object");
  }
  auto object = std::move(lastParseResult_);
  tok_.skipWhitespaceAndComments();
  if (!ql::starts_with(tok_.view(), ")>>")) {
    raise("Expected )>> after the three triple-term components");
  }
  tok_.remove_prefix(3);
  lastParseResult_ = TripleComponent::TripleTerm{
      std::move(subject), std::move(predicate), std::move(object)};
  return true;
}

// ____________________________________________________________________
template <class T>
bool TurtleParser<T>::object() {
  // these produce a single object that becomes part of a triple
  // check blank Node first because _: also could look like a prefix
  if (tripleTerm(TripleTermSyntax::Turtle) || blankNode() || literal() ||
      iri() || collection() || blankNodePropertyList()) {
    emitTriple();
    return true;
  } else {
    return false;
  }
}

// ____________________________________________________________________
template <class T>
bool TurtleParser<T>::literal() {
  return (rdfLiteral() || numericLiteral() || booleanLiteral());
}

// _____________________________________________________________________
template <class T>
bool TurtleParser<T>::blankNodePropertyList() {
  if (!skip<TurtleTokenId::OpenSquared>()) {
    return false;
  }
  // save subject and predicate
  auto savedSubject = activeSubject_;
  auto savedPredicate = activePredicate_;
  // new triple with blank node as object
  auto blank = createAnonNode();
  // the following triples have the blank node as subject
  activeSubject_ = blank;
  check(predicateObjectList());
  check(skip<TurtleTokenId::CloseSquared>());
  // restore subject and predicate
  activeSubject_ = savedSubject;
  activePredicate_ = savedPredicate;
  // The parse result is the current
  lastParseResult_ = std::move(blank);
  return true;
}

// _____________________________________________________________________
template <class T>
bool TurtleParser<T>::collection() {
  if (!skip<TurtleTokenId::OpenRound>()) {
    return false;
  }
  std::vector<TripleComponent> objects;
  while (object()) {
    objects.push_back(std::move(lastParseResult_));
  }
  // The `object` rule creates triples, but those are incomplete in this case,
  // so we remove them again.
  triples_.resize(triples_.size() - objects.size());
  // TODO<joka921> Move such functionality into a general util.
  auto makeIri = [](std::string_view suffix) {
    return TripleComponent::Iri::fromIriref(
        absl::StrCat("<", RDF_PREFIX, suffix, ">"));
  };
  static const auto nil = TripleComponent{makeIri("nil")};
  static const auto first = makeIri("first");
  static const auto rest = makeIri("rest");

  if (objects.empty()) {
    lastParseResult_ = nil;
  } else {
    // Create a new blank node for each collection element.
    std::vector<TripleComponent> blankNodes;
    blankNodes.reserve(objects.size());
    for (size_t i = 0; i < objects.size(); ++i) {
      blankNodes.push_back(createAnonNode());
    }

    // The first blank node (the list head) will be the actual result (subject
    // or object of the triple that contains the collection.
    lastParseResult_ = blankNodes.front();

    // Add the triples for the linked list structure.
    for (size_t i = 0; i < blankNodes.size(); ++i) {
      triples_.push_back({blankNodes[i], first, objects[i]});
      triples_.push_back({blankNodes[i], rest,
                          i + 1 < blankNodes.size() ? blankNodes[i + 1] : nil});
    }
  }
  check(skip<TurtleTokenId::CloseRound>());
  return true;
}

// ____________________________________________________________________________
template <class T>
void TurtleParser<T>::parseDoubleConstant(std::string_view input) {
  double result;
  // The functions used below cannot deal with leading redundant '+' signs.
  if (ql::starts_with(input, '+')) {
    input.remove_prefix(1);
  }
  const char* end = input.data() + input.size();
  auto [firstNonMatching, errorCode] =
      absl::from_chars(input.data(), end, result);
  if (firstNonMatching != end || errorCode != std::errc{}) {
    auto errorMessage = absl::StrCat(
        "Value ", input, " could not be parsed as a floating point value");
    raiseOrIgnoreTriple(errorMessage);
  }
  lastParseResult_ = result;
}

// ____________________________________________________________________________
template <class T>
void TurtleParser<T>::parseIntegerConstant(std::string_view input) {
  if (settings().integerOverflowBehavior_ ==
      TurtleParserIntegerOverflowBehavior::AllToDouble) {
    return parseDoubleConstant(input);
  }
  int64_t result{0};
  // The functions used below cannot deal with leading redundant '+' signs.
  if (ql::starts_with(input, '+')) {
    input.remove_prefix(1);
  }
  auto [firstNonMatching, errorCode] =
      std::from_chars(input.data(), input.data() + input.size(), result);
  if (errorCode == std::errc::result_out_of_range) {
    if (settings().integerOverflowBehavior_ ==
        TurtleParserIntegerOverflowBehavior::OverflowingToDouble) {
      return parseDoubleConstant(input);
    } else {
      auto errorMessage = absl::StrCat(
          "Value ", input,
          " cannot be represented as an integer value inside QLever, "
          "make it a xsd:decimal/xsd:double literal or specify "
          "\"parser-integer-overflow-behavior\"");
      raiseOrIgnoreTriple(errorMessage);
    }
  } else if (firstNonMatching != input.data() + input.size()) {
    auto errorMessage = absl::StrCat(
        "Value ", input, " could not be parsed as an integer value");
    raiseOrIgnoreTriple(errorMessage);
  }
  lastParseResult_ = result;
}

// ______________________________________________________________________
template <class T>
bool TurtleParser<T>::numericLiteral() {
  return doubleParse() || decimal() || integer();
}

// ______________________________________________________________________
template <class T>
bool TurtleParser<T>::integer() {
  if (parseTerminal<TurtleTokenId::Integer>()) {
    parseIntegerConstant(lastToken_);
    return true;
  } else {
    return false;
  }
}

// ______________________________________________________________________
template <class T>
bool TurtleParser<T>::decimal() {
  if (parseTerminal<TurtleTokenId::Decimal>()) {
    parseDoubleConstant(lastToken_);
    return true;
  } else {
    return false;
  }
}

// ____________________________________________________________________________
template <class T>
bool TurtleParser<T>::doubleParse() {
  if (parseTerminal<TurtleTokenId::Double>()) {
    parseDoubleConstant(lastToken_);
    return true;
  } else {
    return false;
  }
}

// _____________________________________________________________________________
template <typename T>
bool NQuadParser<T>::statement() {
  if (!nQuadSubject()) {
    return false;
  }
  this->check(nQuadPredicate() && nQuadObject());
  if (!nQuadGraphLabel()) {
    activeGraphLabel_ = defaultGraphId_;
  }
  this->check(this->template skip<TurtleTokenId::Dot>());
  if (!this->currentTripleIgnoredBecauseOfInvalidLiteral_) {
    this->triples_.push_back(
        {std::move(this->activeSubject_), std::move(this->activePredicate_),
         std::move(activeObject_), std::move(activeGraphLabel_)});
  }
  this->currentTripleIgnoredBecauseOfInvalidLiteral_ = false;
  return true;
}

// _____________________________________________________________________________
template <typename T>
bool NQuadParser<T>::nQuadLiteral() {
  // Disallow multiline literals;
  return Base::rdfLiteralImpl(false);
}

// _____________________________________________________________________________
template <typename T>
bool NQuadParser<T>::nQuadSubject() {
  this->rejectTripleTermInNonObjectPosition();
  if (Base::iriref() || Base::blankNodeLabel()) {
    this->activeSubject_ = std::move(this->lastParseResult_);
    return true;
  }
  return false;
}

// _____________________________________________________________________________

template <typename T>
bool NQuadParser<T>::nQuadPredicate() {
  this->rejectTripleTermInNonObjectPosition();
  if (Base::iriref()) {
    this->activePredicate_ = std::move(this->lastParseResult_);
    return true;
  }
  return false;
}

template <typename T>
bool NQuadParser<T>::nQuadObject() {
  if (Base::tripleTerm(TripleTermSyntax::NQuads) || Base::iriref() ||
      Base::blankNodeLabel() || nQuadLiteral()) {
    this->activeObject_ = std::move(this->lastParseResult_);
    return true;
  }
  return false;
}

// _____________________________________________________________________________
template <typename T>
bool NQuadParser<T>::nQuadGraphLabel() {
  this->rejectTripleTermInNonObjectPosition();
  if (Base::iriref() || Base::blankNodeLabel()) {
    activeGraphLabel_ = std::move(this->lastParseResult_);
    return true;
  }
  return false;
}

// _____________________________________________________________________________
template <typename T>
bool TriGParser<T>::statement() {
  return Base::directive() || block();
}

// _____________________________________________________________________________
template <typename T>
bool TriGParser<T>::block() {
  return namedGraph() || triplesOrGraph() || wrappedGraph() ||
         (Base::triples() && this->template skip<TurtleTokenId::Dot>());
}

// _____________________________________________________________________________
template <typename T>
bool TriGParser<T>::namedGraph() {
  // namedGraph ::= "GRAPH" labelOrSubject wrappedGraph
  if (!this->template parseTerminal<TurtleTokenId::SparqlGraph>()) {
    return false;
  }

  this->check(labelOrSubject());

  auto restoreGraph = switchDefaultGraph(std::move(this->lastParseResult_));
  return this->check(wrappedGraph());
}

// _____________________________________________________________________________
template <typename T>
bool TriGParser<T>::triplesOrGraph() {
  if (!labelOrSubject()) {
    return false;
  }
  {
    // The plain-subject fallback below must see the real default graph, not
    // the one we're switching to here, so the switch is scoped to just this
    // block. Returning from inside it still restores the graph first, since
    // `restoreGraph`'s destructor runs before the function actually returns.
    auto restoreGraph = switchDefaultGraph(std::move(this->lastParseResult_));
    if (wrappedGraph()) {
      return true;
    }
  }

  // It was a plain subject all along (activeSubject_ already set, from
  // labelOrSubject()).
  return this->check(Base::predicateObjectList()) &&
         this->check(this->template skip<TurtleTokenId::Dot>());
}

// _____________________________________________________________________________
template <typename T>
bool TriGParser<T>::labelOrSubject() {
  if (!(Base::blankNode() || Base::iri())) {
    return false;
  }
  this->activeSubject_ = this->lastParseResult_;
  return true;
}

// _____________________________________________________________________________
template <typename T>
bool TriGParser<T>::wrappedGraph() {
  if (!this->template parseTerminal<TurtleTokenId::OpenCurly>()) {
    return false;
  }

  // Loop over the block's triples; unlike at the top level, no directives are
  // allowed here.
  while (!this->template skip<TurtleTokenId::CloseCurly>()) {
    this->check(Base::triples());

    if (!this->template skip<TurtleTokenId::Dot>()) {
      return this->check(this->template skip<TurtleTokenId::CloseCurly>());
    }
  }
  return true;
}

// ______________________________________________________________________
template <class T>
bool TurtleParser<T>::rdfLiteralImpl(bool allowMultilineLiterals) {
  if (!stringParseImpl(allowMultilineLiterals)) {
    return false;
  }

  // A language tag is added to the literal in place. Parsing the datatype IRI
  // overwrites `lastParseResult_`, so the literal has to be moved out of it
  // first. Copying it instead would mean an additional allocation for every
  // literal with a datatype.
  if (langtag()) {
    lastParseResult_.getLiteral().addLanguageTag(lastToken_);
  } else if (skip<TurtleTokenId::DoubleCircumflex>()) {
    auto literal = std::move(lastParseResult_.getLiteral());
    check(iri());
    literalAndDatatypeToTripleComponentImpl(std::move(literal),
                                            lastParseResult_.getIri());
  }

  // It is okay to neither have a langtag nor an XSD datatype.
  return true;
}

// ______________________________________________________________________
template <class T>
void TurtleParser<T>::literalAndDatatypeToTripleComponentImpl(
    TripleComponent::Literal literal, const TripleComponent::Iri& typeIri) {
  AD_CORRECTNESS_CHECK(literal.isPlain());
  std::string_view normalizedLiteralContent = literal.getContent();
  std::string_view type = typeIri.getContent();

  // Helper to handle literals that are invalid for the respective datatype
  auto makeNormalLiteral = [this, &literal, normalizedLiteralContent,
                            type](std::optional<std::exception> error =
                                      std::nullopt) {
    std::string_view errorMsg = error.has_value() ? error.value().what() : "";
    std::string_view sep = error.has_value() ? ": " : "";
    AD_LOG_DEBUG
        << normalizedLiteralContent
        << " could not be parsed as an object of type " << type << sep
        << errorMsg
        << ". It is treated as a plain string literal without datatype "
           "instead."
        << std::endl;
    lastParseResult_ = std::move(literal);
  };

  try {
    if (ad_utility::contains(integerDatatypes_, type)) {
      parseIntegerConstant(normalizedLiteralContent);
    } else if (type == XSD_BOOLEAN_TYPE) {
      if (normalizedLiteralContent == "true") {
        lastParseResult_ = true;
      } else if (normalizedLiteralContent == "false") {
        lastParseResult_ = false;
      } else if (normalizedLiteralContent == "1") {
        lastParseResult_ = Id::makeBoolFromZeroOrOne(true);
      } else if (normalizedLiteralContent == "0") {
        lastParseResult_ = Id::makeBoolFromZeroOrOne(false);
      } else {
        raiseOrIgnoreTriple(absl::StrCat("Invalid boolean literal: '",
                                         normalizedLiteralContent, "'"));
      }
    } else if (ad_utility::contains(floatDatatypes_, type)) {
      parseDoubleConstant(normalizedLiteralContent);
    } else if (type == XSD_DATETIME_TYPE) {
      lastParseResult_ =
          DateYearOrDuration::parseXsdDatetime(normalizedLiteralContent);
    } else if (type == XSD_DATE_TYPE) {
      lastParseResult_ =
          DateYearOrDuration::parseXsdDate(normalizedLiteralContent);
    } else if (type == XSD_GYEARMONTH_TYPE) {
      lastParseResult_ =
          DateYearOrDuration::parseGYearMonth(normalizedLiteralContent);
    } else if (type == XSD_GYEAR_TYPE) {
      lastParseResult_ =
          DateYearOrDuration::parseGYear(normalizedLiteralContent);
    } else if (type == XSD_DAYTIME_DURATION_TYPE) {
      lastParseResult_ =
          DateYearOrDuration::parseXsdDayTimeDuration(normalizedLiteralContent);
    } else if (type == GEO_WKT_LITERAL) {
      // Only WKT literals that are points in the default CRS are folded.
      auto geopoint = GeoPoint::parseFromLiteral(literal, false);
      if (geopoint.has_value()) {
        lastParseResult_ = geopoint.value();
      } else {
        literal.addDatatype(typeIri);
        lastParseResult_ = std::move(literal);
      }
    } else {
      literal.addDatatype(typeIri);
      lastParseResult_ = std::move(literal);
    }
  } catch (const DateParseException& ex) {
    makeNormalLiteral(ex);
  } catch (const DateOutOfRangeException& ex) {
    makeNormalLiteral(ex);
  } catch (const DurationParseException& ex) {
    makeNormalLiteral(ex);
  } catch (const DurationOverflowException& ex) {
    makeNormalLiteral(ex);
  } catch (const CoordinateOutOfRangeException& ex) {
    makeNormalLiteral(ex);
  } catch (const std::exception& e) {
    raise(e.what());
  }
}

// _____________________________________________________________________________
template <class Tokenizer_T>
void TurtleParser<Tokenizer_T>::raiseDisallowedPrefixOrBaseError() const {
  AD_CORRECTNESS_CHECK(useSimplifiedGrammar_);
  raise(
      "@prefix or @base directives need to be at the beginning of the file "
      "when using the parallel parser. Later redundant redefinitions are "
      "fine. Use '--parallel-parsing false' if you can't guarantee this. If "
      "the reason for this error is that the input is a concatenation of "
      "Turtle files, each of which has the prefixes at the beginning, you "
      "should feed the files to QLever separately instead of concatenated");
}

// _____________________________________________________________________________
template <class Tokenizer_T>
void TurtleParser<Tokenizer_T>::setPrefixOrThrow(
    const std::string& key, const ad_utility::triple_component::Iri& prefix) {
  if (useSimplifiedGrammar_ &&
      (!prefixMap().contains(key) || prefixMap()[key] != prefix)) {
    raiseDisallowedPrefixOrBaseError();
  }
  prefixMap()[key] = prefix;
}

// _____________________________________________________________________________
template <class Tokenizer_T>
void TurtleParser<Tokenizer_T>::setBaseIriOrThrow(
    const ad_utility::triple_component::Iri& iri) {
  qlever::util::ParsedIri uri{iri.getContent()};
  // A relative base IRI is resolved against the previous base IRI (if any) by
  // `iriref()`, so a base IRI without a scheme cannot be used for anything.
  if (!uri.hasScheme()) {
    raise(absl::StrCat("The base IRI ", iri.toStringRepresentation(),
                       " is not an absolute IRI (it has no scheme)"));
  }
  if (useSimplifiedGrammar_ &&
      (!baseIri().has_value() || baseIri().value() != uri)) {
    raiseDisallowedPrefixOrBaseError();
  }
  baseIri() = std::move(uri);
}

// ______________________________________________________________________
template <class T>
TripleComponent TurtleParser<T>::literalAndDatatypeToTripleComponent(
    std::string_view normalizedLiteralContent,
    const TripleComponent::Iri& typeIri,
    const EncodedIriManager& encodedIriManager) {
  RdfStringParser<TurtleParser<T>> parser{&encodedIriManager};

  parser.literalAndDatatypeToTripleComponentImpl(
      TripleComponent::Literal::literalWithNormalizedContent(
          normalizedLiteralContent),
      typeIri);
  return std::move(parser.lastParseResult_);
}

// ______________________________________________________________________
template <class T>
bool TurtleParser<T>::booleanLiteral() {
  if (parseTerminal<TurtleTokenId::True>()) {
    lastParseResult_ = true;
    return true;
  } else if (parseTerminal<TurtleTokenId::False>()) {
    lastParseResult_ = false;
    return true;
  } else {
    return false;
  }
}

// ______________________________________________________________________
template <class T>
bool TurtleParser<T>::stringParseImpl(bool allowMultilineLiterals) {
  AD_CORRECTNESS_CHECK(!allowMultilineLiterals || !useSimplifiedGrammar_);
  // manually parse strings for efficiency
  auto view = tok_.view();
  size_t startPos = 0;
  size_t endPos = 1;
  static constexpr std::array<std::string_view, 4> quotes{R"(""")", R"(''')",
                                                          "\"", "\'"};
  bool foundString = false;
  for (const auto& q : quotes) {
    if (ql::starts_with(view, q)) {
      foundString = true;
      startPos = q.size();
      if (!allowMultilineLiterals && q.size() > 1) {
        if (useSimplifiedGrammar_) {
          raise(
              "Found a multiline string literal with the parallel parser. This "
              "is not supported. Please use `--parallel-parsing false` or "
              "remove the multiline string literal.");
        }
        return false;
      }
      endPos = view.find(q, startPos);
      while (endPos != std::string::npos) {
        if (view[endPos - 1] == '\\') {
          size_t numBackslash = 1;
          auto slashPos = endPos - 2;
          while (view[slashPos] == '\\') {
            slashPos--;
            numBackslash++;
          }
          if (numBackslash % 2 == 0) {
            // even number of backslashes means that the quote we found has not
            // been escaped
            break;
          }
          endPos = view.find(q, endPos + 1);
        } else {
          // no backslash before " , the string has definitely ended
          break;
        }
      }
      break;
    }
  }
  if (!foundString) {
    return false;
  }
  if (endPos == std::string::npos) {
    raise("Unterminated string literal");
  }
  // also include the quotation marks in the word
  try {
    lastParseResult_ = TripleComponent::Literal::fromEscapedRdfLiteral(
        view.substr(0, endPos + startPos));
  } catch (const RdfEscaping::InvalidNumericEscapeException& e) {
    raiseOrIgnoreTriple(e.what());
    // The triple is ignored, so any literal will do.
    lastParseResult_ = TripleComponent::Literal::fromEscapedRdfLiteral("\"\"");
  }
  tok_.remove_prefix(endPos + startPos);
  return true;
}

// ______________________________________________________________________
template <class T>
bool TurtleParser<T>::iri() {
  // irirefs always start with "<", prefixedNames never, so the lookahead always
  // works
  auto res = iriref() || prefixedName();
  if (!res) {
    return res;
  }
  const auto& s = lastParseResult_.getIri().toStringRepresentation();
  auto optId = encodedIriManager().encode(s);
  if (optId.has_value()) {
    lastParseResult_ = optId.value();
  }
  return res;
}

// _____________________________________________________________________
template <class T>
bool TurtleParser<T>::prefixedName() {
  if constexpr (T::UseRelaxedParsing) {
    if (!(pnameLnRelaxed() || pnameNS())) {
      return false;
    }
  } else {
    if (!pnameNS()) {
      return false;
    }
    parseTerminal<TurtleTokenId::PnLocal, false>();
  }
  lastParseResult_ = TripleComponent::Iri::fromPrefixAndSuffix(
      expandPrefix(activePrefix_), lastToken_);
  return true;
}

// _____________________________________________________________________
template <class T>
bool TurtleParser<T>::blankNode() {
  return blankNodeLabel() || anon();
}

// _______________________________________________________________________
template <class T>
template <TurtleTokenId terminal, bool SkipWhitespaceBefore>
bool TurtleParser<T>::parseTerminal() {
  if constexpr (SkipWhitespaceBefore) {
    tok_.skipWhitespaceAndComments();
  }
  auto [success, word] = tok_.template getNextToken<terminal>();
  if (success) {
    lastToken_ = word;
    return true;
  } else {
    return false;
  }
  return false;
}

// _____________________________________________________________________________
template <class Tokenizer_T>
void TurtleParser<Tokenizer_T>::emitTriple() {
  if (!currentTripleIgnoredBecauseOfInvalidLiteral_) {
    triples_.push_back(
        {activeSubject_, activePredicate_, lastParseResult_, defaultGraphIri_});
  }
  currentTripleIgnoredBecauseOfInvalidLiteral_ = false;
}

// _____________________________________________________________________________
template <class Tokenizer_T>
bool TurtleParser<Tokenizer_T>::check(bool result) const {
  if (result) {
    return true;
  } else {
    raise("A check for a required element failed");
  }
}

// _____________________________________________________________________________
template <class Tokenizer_T>
const TripleComponent::Iri& TurtleParser<Tokenizer_T>::expandPrefix(
    const std::string& prefix) {
  auto it = prefixMap().find(prefix);
  if (it == prefixMap().end()) {
    raise("Prefix " + prefix +
          " was not previously defined using a PREFIX or @prefix "
          "declaration");
  }
  return it->second;
}

// _____________________________________________________________________________
template <class Tokenizer_T>
BlankNode TurtleParser<Tokenizer_T>::createAnonNode() {
  return {true, absl::StrCat(blankNodePrefix_, "_", numBlankNodes_++)};
}

// ________________________________________________________________________
template <class T>
bool TurtleParser<T>::blankNodeLabel() {
  bool res = parseTerminal<TurtleTokenId::BlankNodeLabel>();
  if (res) {
    // Add a special prefix to ensure that the manually specified blank nodes
    // never interfere with the automatically generated ones. The `substr`
    // removes the leading `_:` which will be added again by the `BlankNode`
    // constructor. We use `fileBlankNodePrefix_` to ensure that blank nodes
    // with the same label from different files are treated as different, but
    // blank nodes with the same label from the same file (even when parsed in
    // parallel) are treated as the same.
    lastParseResult_ =
        BlankNode{false, absl::StrCat(fileBlankNodePrefix_, "_",
                                      std::string_view{lastToken_}.substr(2))};
  }
  return res;
}

// _____________________________________________________________________________
template <class Tokenizer_T>
bool TurtleParser<Tokenizer_T>::anon() {
  if (!parseTerminal<TurtleTokenId::Anon>()) {
    return false;
  }
  lastParseResult_ = createAnonNode();
  return true;
}

// __________________________________________________________________________
template <class T>
bool TurtleParser<T>::pnameNS() {
  if (parseTerminal<TurtleTokenId::PnameNS>()) {
    // this also includes a ":" which we do not need, hence the "-1"
    activePrefix_ = lastToken_.substr(0, lastToken_.size() - 1);
    lastToken_.clear();
    return true;
  } else {
    return false;
  }
}

// ________________________________________________________________________
template <class T>
bool TurtleParser<T>::pnameLnRelaxed() {
  // relaxed parsing, only works if the greedy parsing of the ":"
  // is ok
  tok_.skipWhitespaceAndComments();
  auto view = tok_.view();
  // Characters that can be part of neither the prefix nor the local name of a
  // prefixed name, unless they are escaped. They are used below to determine
  // where the prefix and the local name end.
  //
  // NOTE: The `:` (the last of the `prefixDelimiters`) terminates the prefix,
  // but may legally occur inside a local name, hence it is not one of the
  // delimiters of the local name. Instead, those include the `\` that starts
  // an escape sequence.
  constexpr std::string_view prefixDelimiters = " \t\r\n,;[]():";
  constexpr std::string_view localNameDelimitersAndEscape = " \t\r\n,;[]()\\";
  static_assert(prefixDelimiters.substr(0, prefixDelimiters.size() - 1) ==
                localNameDelimitersAndEscape.substr(
                    0, localNameDelimitersAndEscape.size() - 1));
  static constexpr ad_utility::CharLookupTable prefixDelimiterTable =
      ad_utility::makeCharLookupTable(prefixDelimiters);
  static constexpr ad_utility::CharLookupTable localNameDelimiterOrEscapeTable =
      ad_utility::makeCharLookupTable(localNameDelimitersAndEscape);
  // If anything but a `:` comes first, this is not a prefixed name, but for
  // example the `[` of a blank node property list.
  auto pos = ad_utility::findFirstOfWithLookupTable(view, prefixDelimiterTable);
  if (pos == std::string::npos || view[pos] != ':') {
    return false;
  }
  // Find the end of the local name, which is the first delimiter that is not
  // escaped. An escape sequence like `\;` or `\,` (see `PN_LOCAL_ESC` in the
  // Turtle grammar) is skipped as a whole. It is resolved later, when the
  // local name is unescaped.
  //
  // NOTE: A `\` at the end of the input is a `ParseException`, so that
  // `RdfStreamParser` retries with more input when its buffer ends there.
  auto findDelimiterOrEscape = [&view](size_t start) {
    return ad_utility::findFirstOfWithLookupTable(
        view, localNameDelimiterOrEscapeTable, start);
  };
  auto posEnd = findDelimiterOrEscape(pos + 1);
  while (posEnd != std::string::npos && view[posEnd] == '\\') {
    if (posEnd + 1 == view.size()) {
      raise("Prefixed name ends with an incomplete escape sequence");
    }
    posEnd = findDelimiterOrEscape(posEnd + 2);
  }
  if (posEnd == std::string::npos) {
    // make tests work
    posEnd = view.size();
  }
  auto localName = view.substr(pos + 1, posEnd - (pos + 1));
  // Remove all trailing unescaped dots from the local name. A local name may
  // contain a `.`, but must not end with one (see `PN_LOCAL` in the Turtle
  // grammar). A trailing `.` ends the statement, as in `ex:s ex:p ex:o.`.
  //
  // NOTE: An escaped backslash is illegal in a prefixed name, so a `\` in
  // front of a `.` always escapes it.
  auto endsWithUnescapedDot = [](std::string_view s) {
    return ql::ends_with(s, '.') &&
           !ql::ends_with(s.substr(0, s.size() - 1), '\\');
  };
  while (endsWithUnescapedDot(localName)) {
    localName.remove_suffix(1);
  }
  activePrefix_ = view.substr(0, pos);
  lastToken_ = localName;
  // we do not remove the whitespace or the ,; since they are needed
  tok_.remove_prefix(pos + 1 + localName.size());
  return true;
}

// _____________________________________________________________________
template <class T>
bool TurtleParser<T>::iriref() {
  // First make a cheap and simple check if we find `<...>` in the current
  // line (we don't care about the characters in between). If not, this is
  // certainly not an IRI reference.
  tok_.skipWhitespaceAndComments();
  auto view = tok_.view();
  if (!ql::starts_with(view, '<')) {
    return false;
  }
  static constexpr ad_utility::CharLookupTable irirefDelimiterTable =
      ad_utility::makeCharLookupTable("<>\"\n");
  auto endPos =
      ad_utility::findFirstOfWithLookupTable(view, irirefDelimiterTable, 1);
  if (endPos == std::string::npos || view[endPos] != '>') {
    raise(
        "Unterminated IRI reference (found '<' but no '>' before "
        "one of the following characters: <, \", newline)");
  }

  auto resolveIri = [this](std::string_view iri) {
    try {
      if (baseIri().has_value()) {
        lastParseResult_ = TripleComponent::Iri::fromIrirefConsiderBase(
            iri, baseIri().value());
      } else {
        lastParseResult_ = TripleComponent::Iri::fromIriref(iri);
      }
    } catch (const RdfEscaping::InvalidNumericEscapeException& e) {
      raise(e.what());
    }
  };
  // In relaxed mode, that is all we check. Otherwise, we check if the IRI is
  // standard-compliant. If not, we output a warning and try to parse it in a
  // more relaxed way.
  if constexpr (T::UseRelaxedParsing) {
    tok_.remove_prefix(endPos + 1);
    resolveIri(view.substr(0, endPos + 1));
    return true;
  } else {
    if (!parseTerminal<TurtleTokenId::Iriref>()) {
      AD_LOG_WARN << "IRI ref not standard-compliant: "
                  << view.substr(0, endPos + 1) << std::endl;
      if (!parseTerminal<TurtleTokenId::IrirefRelaxed>()) {
        return false;
      }
    }
    resolveIri(lastToken_);
    return true;
  }
}

// ______________________________________________________________________
template <class T>
typename RdfStreamParser<T>::TurtleParserBackupState
RdfStreamParser<T>::backupState() const {
  TurtleParserBackupState b;
  b.numBlankNodes_ = this->numBlankNodes_;
  b.numTriples_ = this->triples_.size();
  b.tokenizerPosition_ = this->tok_.data().data();
  b.tokenizerSize_ = this->tok_.data().size();
  return b;
}

// ____________________________________________________________________________
template <class T>
bool RdfStreamParser<T>::resetStateAndRead(
    RdfStreamParser::TurtleParserBackupState* bPtr) {
  auto& b = *bPtr;
  auto nextBytesOpt = driver_.value().getNextBlock();
  if (!nextBytesOpt || nextBytesOpt.value().empty()) {
    // there are no more decompressed bytes, just continue with what we've got
    // do not alter any internal state.
    return false;
  }

  auto nextBytes = std::move(nextBytesOpt.value());

  // return to the state of the last backup
  this->numBlankNodes_ = b.numBlankNodes_;
  AD_CONTRACT_CHECK(this->triples_.size() >= b.numTriples_);
  this->triples_.resize(b.numTriples_);
  this->tok_.reset(b.tokenizerPosition_, b.tokenizerSize_);

  qlever::parser::ByteBlock buf;

  // Used for a more informative error message when a parse error occurs (see
  // function "raise").
  numBytesBeforeCurrentBatch_ += byteVec_.size() - tok_.data().size();
  buf.resize(tok_.data().size() + nextBytes.size());
  memcpy(buf.data(), tok_.data().data(), tok_.data().size());
  memcpy(buf.data() + tok_.data().size(), nextBytes.data(), nextBytes.size());
  byteVec_ = std::move(buf);
  tok_.reset(byteVec_.data(), byteVec_.size());

  AD_LOG_TRACE << "Successfully decompressed next batch of " << nextBytes.size()
               << " << bytes to parser\n";

  // repair the backup state, its pointers might have changed due to
  // reallocation
  b = backupState();
  return true;
}

template <class T>
void RdfStreamParser<T>::initialize(const qlever::InputFileSpecification& spec,
                                    ad_utility::MemorySize blocksize) {
  this->clear();
  this->setInputName(spec.filename());
  this->baseIri() = initialBaseIriFromSpec(spec);
  // Make sure that a block of data ends with a newline. This is important for
  // two reasons:
  //
  // 1. A block of data must not end in the middle of a comment. Otherwise the
  // remaining part of the comment, which is prepended to the next block, is
  // not recognized as a comment.
  //
  // 2. A block of data must not end with a `.` (without subsequent newline).
  // The reason is that with a `.` at the end, we cannot decide whether we are
  // in the middle of a `PN_LOCAL` (that continues in the next buffer) or at the
  // end of a statement.
  driver_.emplace(spec, blocksize, detail::findEndOfLastNewline, "a newline");
  // Read the first block and initialize the tokenizer.
  if (auto res = driver_.value().getNextBlock(); res.has_value()) {
    byteVec_ = std::move(res.value());
    tok_.reset(byteVec_.data(), byteVec_.size());
  } else {
    AD_LOG_WARN
        << "The input stream for the turtle parser seems to contain no data!\n";
  }
}

// _____________________________________________________________________________
template <class T>
std::optional<std::vector<TurtleTriple>> RdfStreamParser<T>::getBatch(
    std::vector<TurtleTriple> buffer) {
  // Parse into the buffer that the caller has passed back, so that its
  // capacity is reused.
  this->setTripleBuffer(std::move(buffer));
  // If parsing a statement fails because our buffer ends before the end of
  // that statement, we need to be able to recover.
  TurtleParserBackupState b = backupState();
  // Always parse a batch of triples at once to make up for the relatively
  // expensive backup calls.
  while (triples_.size() < PARSER_MIN_TRIPLES_AT_ONCE && !isParserExhausted_) {
    bool parsedStatement;
    std::optional<ParseException> ex;
    // If this buffer reads from a memory-mapped file, then exceptions are
    // immediately rethrown. If we are reading from a stream in chunks of
    // bytes, we can try again with a larger buffer.
    try {
      parsedStatement = T::statement();
    } catch (const typename T::ParseException& p) {
      parsedStatement = false;
      ex = p;
    }

    if (!parsedStatement) {
      // we read chunks of memories in a buffered way
      // try to parse with a larger buffer and repeat the reading process
      // (maybe the failure was due to statements crossing our block).
      if (resetStateAndRead(&b)) {
        // we have successfully extended our buffer
        if (byteVec_.size() > RDF_PARSER_MAX_TOTAL_BUFFER_SIZE().getBytes()) {
          std::string_view unparsed = tok_.view();
          AD_LOG_ERROR << "Could not parse " << PARSER_MIN_TRIPLES_AT_ONCE
                       << " Within " << RDF_PARSER_MAX_TOTAL_BUFFER_SIZE()
                       << " of Turtle input\n";
          AD_LOG_ERROR << "If you really have Turtle input with such a "
                          "long structure please recompile with adjusted "
                          "constants in ConstantsIndexCreation.h or "
                          "decompress your file and "
                          "use --file-format mmap\n";
          AD_LOG_INFO << "Logging first 1000 unparsed characters\n";
          AD_LOG_INFO << unparsed.substr(0, 1000) << std::endl;
          if (ex.has_value()) {
            throw ex.value();
          } else {
            this->raise(
                "Too many bytes parsed without finishing a turtle "
                "statement");
          }
        }
        // we have reset our state to a safe position and now have more
        // bytes to try, so just go to the next iterations
        continue;
      } else {
        // there are no more bytes in the buffer
        if (ex.has_value()) {
          throw ex.value();
        } else {
          // we are at the end of an input stream without an exception
          // the input is exhausted, but we still may retrieve
          // triples parsed so far, check if we have indeed parsed through
          // the complete input
          tok_.skipWhitespaceAndComments();
          std::string_view unparsed = tok_.view();
          if (!unparsed.empty()) {
            AD_LOG_INFO << "Parsing of line has Failed, but parseInput is not "
                           "yet exhausted. Remaining bytes: "
                        << unparsed.size() << '\n';
            AD_LOG_INFO << "Logging first 1000 unparsed characters\n";
            AD_LOG_INFO << unparsed.substr(0, 1000) << std::endl;
          }
          isParserExhausted_ = true;
          break;
        }
      }
    }
  }

  if (triples_.empty()) {
    return std::nullopt;
  }
  return std::exchange(triples_, {});
}

// ____________________________________________________________________________
template <typename Parser>
bool RdfParallelParsingState<Parser>::parseHeaderStep(
    std::optional<qlever::parser::ByteBlock> block) {
  if (!declarationParser_.has_value()) {
    declarationParser_.emplace(encodedIriManager_);
    declarationParser_.value().setInputName(inputName_);
    // Start with the initial base IRI (see the constructor).
    declarationParser_.value().header() = header_;
  }
  auto& declarationParser = declarationParser_.value();
  std::string_view remainder;
  if (block.has_value()) {
    numBytesInHeader_ += block.value().size();
    declarationParser.setInputStream(std::move(block.value()));
    while (declarationParser.parseDirectiveManually()) {
      // Nothing to do, all the work happens inside `parseDirectiveManually`.
    }
    remainder = declarationParser.getUnparsedRemainder();
    // The declarations span more than this block, so we need the next one.
    if (remainder.empty()) {
      return true;
    }
  } else {
    AD_LOG_WARN
        << "Empty input to the TURTLE parser, is this what you intended?"
        << std::endl;
  }
  header_ = std::move(declarationParser.header());
  // The `remainder` of the last block is not part of the header, all the bytes
  // that were counted above are.
  numBytesInHeader_ -= remainder.size();
  remainderFromInitialization_.reserve(remainder.size());
  ql::ranges::copy(remainder, std::back_inserter(remainderFromInitialization_));
  declarationParser_.reset();
  return false;
}

// ____________________________________________________________________________
template <typename Parser>
std::vector<TurtleTriple> RdfParallelParsingState<Parser>::parseBatch(
    qlever::parser::ByteBlock batch, size_t positionOffset,
    std::vector<TurtleTriple> buffer) const {
  RdfStringParser<Parser> parser{encodedIriManager_, defaultGraphIri_,
                                 settings_};
  parser.header() = header_;
  parser.useSimplifiedGrammar();
  parser.setPositionOffset(positionOffset);
  parser.setInputName(inputName_);
  // Ensure that all sub-parsers use the same file-level blank node prefix
  // so that user-specified blank node labels (_:foo) have the same ID
  // across all batches of the same file.
  parser.setFileBlankNodePrefix(fileBlankNodePrefix_);
  // Parse into the buffer that the caller has passed back, so that its
  // capacity is reused across the (short-lived) worker parsers.
  parser.setTripleBuffer(std::move(buffer));
  parser.setInputStream(std::move(batch));
  return parser.parseAndReturnAllTriples();
}

// _____________________________________________________________________________
TripleComponent defaultGraphFromSpec(
    const qlever::InputFileSpecification& spec) {
  if (spec.defaultGraph_.has_value()) {
    return TripleComponent::Iri::fromIrirefWithoutBrackets(
        spec.defaultGraph_.value());
  }
  return qlever::specialIds().at(DEFAULT_GRAPH_IRI);
}

// _____________________________________________________________________________
std::optional<qlever::util::ParsedIri> initialBaseIriFromSpec(
    const qlever::InputFileSpecification& spec) {
  const auto& baseIri = spec.baseIri_;
  if (!baseIri.has_value()) {
    return std::nullopt;
  }
  // Angle brackets are not allowed in an IRI. Without this check, the
  // `<http` of `<http://ex/>` would be taken as the scheme, and every resolved
  // IRI would start with `<<http://ex/`.
  const auto& iri = baseIri->iriWithoutAngleBrackets();
  if (iri.find_first_of("<>") != std::string::npos) {
    throw std::runtime_error(absl::StrCat(
        "The base IRI \"", iri, "\" of the input \"", spec.filename(),
        "\" contains `<` or `>`. Specify the base IRI without angle brackets, "
        "for example `http://example.org/` instead of "
        "`<http://example.org/>`"));
  }
  // Like a base IRI that is declared in the input (see `setBaseIriOrThrow`),
  // the initial base IRI must be absolute.
  if (!baseIri->hasScheme()) {
    throw std::runtime_error(absl::StrCat(
        "The base IRI ", baseIri->toIriString(), " of the input \"",
        spec.filename(), "\" is not an absolute IRI (it has no scheme)"));
  }
  return baseIri;
}

// Create an `RdfStreamParser` for a single file of an
// `InputFileSpecification`, i.e. a parser that parses that file serially. Only
// the inner parser depends on the filetype (Turtle or N-Quads);
// `input.parseInParallel_` is ignored, see the comment on
// `RdfMultifileParser`, the only caller of this function.
template <typename TokenizerT>
static std::unique_ptr<RdfParserBase> makeStreamParserForSingleFile(
    const qlever::InputFileSpecification& input, const EncodedIriManager* ev,
    ad_utility::MemorySize bufferSize, RdfParserSettings settings) {
  auto makeRdfParserImpl = ad_utility::ApplyAsValueIdentity{
      [&input, &bufferSize, ev,
       &settings](auto filetype) -> std::unique_ptr<RdfParserBase> {
        using InnerParser = std::conditional_t<
            filetype == 1, TurtleParser<TokenizerT>,
            std::conditional_t<filetype == 2, TriGParser<TokenizerT>,
                               NQuadParser<TokenizerT>>>;
        return std::make_unique<RdfStreamParser<InnerParser>>(
            input, bufferSize, ev, defaultGraphFromSpec(input), settings);
      }};

  // The call to `callFixedSize` lifts runtime integers to compile time
  // integers. We use it here to create the correct combination of template
  // arguments. The explicit `<2>` is required: the default max value
  // (`DEFAULT_MAX_NUM_COLUMNS_STATIC_ID_TABLE`) is only 1 under
  // `QLEVER_CHEAPER_COMPILATION`, which would silently fold `TriG` (2) back
  // to `NQuad` (0).
  return ad_utility::callFixedSize<2>(
      std::array{input.filetype_ == qlever::Filetype::Turtle
                     ? 1
                     : (input.filetype_ == qlever::Filetype::TriG ? 2 : 0)},
      makeRdfParserImpl);
}

// _____________________________________________________________________________
void RdfMultifileParser::parseFileAndPushBatches(
    const qlever::InputFileSpecification& file,
    ad_utility::MemorySize bufferSize) {
  try {
    auto parser = settings().useRelaxedParsing_
                      ? makeStreamParserForSingleFile<TokenizerCtre>(
                            file, &encodedIriManager(), bufferSize, settings())
                      : makeStreamParserForSingleFile<Tokenizer>(
                            file, &encodedIriManager(), bufferSize, settings());
    while (auto batch = parser->getBatch()) {
      bool active = finishedBatchQueue_.push(std::move(batch.value()));
      if (!active) {
        // The queue was finished prematurely; stop to avoid deadlocks.
        return;
      }
    }
  } catch (...) {
    finishedBatchQueue_.pushException(std::current_exception());
  }
}

// ______________________________________________________________
RdfMultifileParser::RdfMultifileParser(
    ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
    const EncodedIriManager* encodedIriManager,
    ad_utility::MemorySize bufferSize, RdfParserSettings settings)
    : RdfParserBase(encodedIriManager, settings) {
  // Feed all the input files to the `parsingQueue_`.
  auto makeParsers = [files = std::move(files), bufferSize, this]() mutable {
    for (auto& file : files) {
      // This parser has no parallel parser for a single file, see the class
      // comment.
      if (file.parseInParallel_) {
        AD_LOG_WARN << "Parallel parsing was requested for the input file \""
                    << file.filename()
                    << "\", but this parser parses each file serially; "
                       "ignoring the request"
                    << std::endl;
      }
      bool active = parsingQueue_.push(
          absl::bind_front(&RdfMultifileParser::parseFileAndPushBatches, this,
                           std::move(file), bufferSize));
      if (!active) {
        // The queue was finished prematurely; stop to avoid deadlocks.
        break;
      }
    }
    // Every input has been fed into the `parsingQueue_`. After the call to
    // `finish()` returns, the parsing has completed and all the results have
    // been pushed into the `finishedBatchQueue_`, which we then also finish to
    // inform the consuming code, that there will be no more parse results.
    parsingQueue_.finish();
    finishedBatchQueue_.finish();
  };
  feederThread_ = ad_utility::JThread{std::move(makeParsers)};
}

// _____________________________________________________________________________
RdfMultifileParser::~RdfMultifileParser() {
  ad_utility::ignoreExceptionIfThrows(
      [this] {
        // Note the order of these calls is important, see the constructor that
        // sets up the `feederThread_`.
        parsingQueue_.finish();
        finishedBatchQueue_.finish();
        if (feederThread_.joinable()) {
          feederThread_.join();
        }
      },
      "During the destruction of an RdfMultifileParser");
}

// _____________________________________________________________________________
std::optional<std::vector<TurtleTriple>> RdfMultifileParser::getBatch(
    [[maybe_unused]] std::vector<TurtleTriple> buffer) {
  return finishedBatchQueue_.pop();
}

// Explicit instantiations
template class TurtleParser<Tokenizer>;
template class TurtleParser<TokenizerCtre>;
template class TriGParser<Tokenizer>;
template class TriGParser<TokenizerCtre>;
template class RdfStreamParser<TurtleParser<Tokenizer>>;
template class RdfStreamParser<TurtleParser<TokenizerCtre>>;
template class RdfParallelParsingState<TurtleParser<Tokenizer>>;
template class RdfParallelParsingState<TurtleParser<TokenizerCtre>>;
template class RdfParallelParsingState<NQuadParser<Tokenizer>>;
template class RdfParallelParsingState<NQuadParser<TokenizerCtre>>;
template class RdfStreamParser<NQuadParser<Tokenizer>>;
template class RdfStreamParser<NQuadParser<TokenizerCtre>>;
template class RdfStreamParser<TriGParser<Tokenizer>>;
template class RdfStreamParser<TriGParser<TokenizerCtre>>;
template class RdfParallelParsingState<TriGParser<Tokenizer>>;
template class RdfParallelParsingState<TriGParser<TokenizerCtre>>;
