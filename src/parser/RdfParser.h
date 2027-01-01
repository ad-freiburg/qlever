// Copyright 2018 - 2026 The QLever Authors, in particular:
//
// 2018 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_PARSER_RDFPARSER_H
#define QLEVER_SRC_PARSER_RDFPARSER_H

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest_prod.h>

#include <atomic>
#include <locale>
#include <optional>
#include <stdexcept>
#include <string_view>

#include "backports/three_way_comparison.h"
#include "global/Constants.h"
#include "global/SpecialIds.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/InputFileSpecification.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "parser/AsyncBlockSource.h"
#include "parser/AsyncFileBlockDriver.h"
#include "parser/TripleComponent.h"
#include "parser/TurtleTokenId.h"
#include "parser/data/BlankNode.h"
#include "util/Exception.h"
#include "util/HashMap.h"
#include "util/Iterators.h"
#include "util/Log.h"
#include "util/ParseException.h"
#include "util/ParsedIri.h"
#include "util/TaskQueue.h"
#include "util/ThreadSafeQueue.h"

// Syntax used for parsing the components of an RDF triple term.
enum class TripleTermSyntax { Turtle, NQuads };

enum class TurtleParserIntegerOverflowBehavior {
  Error,
  OverflowingToDouble,
  AllToDouble
};

// The settings that control how an RDF parser deals with the input. They are
// the same for all the parsers of an index build, so the parsers that handle
// several files (`RdfMultifileParser` and `RdfAsyncMultifileParser`) take them
// in their constructor and pass them on to every parser that they create for a
// single file or for a block of a file.
struct RdfParserSettings {
  // How to handle integer literals that overflow QLever's 64-bit integers.
  TurtleParserIntegerOverflowBehavior integerOverflowBehavior_ =
      TurtleParserIntegerOverflowBehavior::Error;
  // If true then triples with invalid literals (for example
  // "noNumber"^^xsd:integer) are ignored. If false an exception is thrown when
  // such literals are encountered.
  bool invalidLiteralsAreSkipped_ = false;
  // If true, the faster `TokenizerCtre` is used instead of the
  // standard-compliant `Tokenizer` (see the comment on `TurtleParser` below
  // for the limitations of the relaxed mode).
  //
  // NOTE: This setting is only evaluated by the parsers that handle several
  // files, when they choose the parser for a single file. The parsers for a
  // single file have the tokenizer as a template parameter.
  bool useRelaxedParsing_ = false;
};

namespace detail {
// Find the end of the last match of the regex `[\r\n]+` in `input`, or
// `std::nullopt` if there is no match. Used by the serial `RdfStreamParser`,
// which backs up if a statement crosses a block boundary (see
// `resetStateAndRead`), so it only needs a position at which the meaning of the
// input doesn't depend on the previous block. The end of a newline is such a
// position: a comment ends at the newline, and a `PN_LOCAL` can't contain one
// (its only escapes are `%XX` and `\` plus one of `_~.-!$&'()*+,;=/?#@%`).
// Ending directly after the dot would not do, because such a dot may also be
// part of a `PN_LOCAL` like `ex:foo.bar`. See `RdfStreamParser::initialize`.
std::optional<size_t> findEndOfLastNewline(std::string_view input);

// Find the end of the last match of the regex `\.[\t ]*[\r\n]+` in `input`
// that is not commented out, or `std::nullopt` if there is none. Used by the
// parallel `RdfAsyncParallelParser`, whose sub-parsers can't back up into the
// previous block. To detect a comment, the line of the dot is inspected from
// its beginning, so `input` must start at the beginning of a line, which
// `AsyncStatementBoundaryBlockSource` guarantees. A dot inside a multiline
// literal can still fool the search, which is why the parallel parser rejects
// those, see `TurtleParser::stringParseImpl`.
std::optional<size_t> findEndOfLastStatement(std::string_view input);

// The human-readable description of what `findEndOfLastStatement` looks for,
// used in the error messages of `AsyncStatementBoundaryBlockSource`. It
// mentions the newline explicitly, because that (and not the dot) is the part
// of the rule that a valid Turtle file can violate.
inline constexpr std::string_view blockBoundaryDescription =
    "a dot that is followed by a newline and is not commented out. Turtle "
    "itself does not require that newline, but QLever does, so that it can "
    "split the input into blocks without parsing it";
}  // namespace detail

struct TurtleTriple {
  // The subject can be IRI or BlankNode, but the IRI can also be directly
  // folded into the ID.
  TripleComponent subject_;
  // The predicate can an IRI which can also be directly folded into the ID.
  TripleComponent predicate_;
  TripleComponent object_;
  TripleComponent graphIri_ = qlever::specialIds().at(DEFAULT_GRAPH_IRI);

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(TurtleTriple, subject_,
                                              predicate_, object_, graphIri_)
};

// A base class for all the different turtle and N-Quad parsers.
class RdfParserBase {
 private:
  // The settings of this parser, see `RdfParserSettings`.
  RdfParserSettings settings_;

  const EncodedIriManager* encodedIriManager_;

  // The name of the input that this parser reads (typically a filename, see
  // `qlever::InputFileSpecification::filename`), used in error messages. It is
  // empty for parsers that read from an unnamed input, for example the
  // `RdfStringParser` that parses a single term of a SPARQL query.
  std::string inputName_;

 public:
  virtual ~RdfParserBase() = default;

  explicit RdfParserBase(const EncodedIriManager* encodedIriManager,
                         RdfParserSettings settings = {})
      : settings_{settings}, encodedIriManager_{encodedIriManager} {}

  // The settings of this parser, see `RdfParserSettings`.
  RdfParserSettings& settings() { return settings_; }
  const RdfParserSettings& settings() const { return settings_; }

  // The name of the input that this parser reads, see `inputName_`. An index
  // build parses many inputs at the same time, so naming the input is what
  // makes an error message actionable.
  void setInputName(std::string inputName) {
    inputName_ = std::move(inputName);
  }
  const std::string& inputName() const { return inputName_; }

  // Get the offset (relative to the beginning of the file) of the first byte
  // that has not yet been dealt with by the parser.
  [[nodiscard]] virtual size_t getParsePosition() const = 0;

  // Main access method to the parser. Return the next batch of triples, or
  // `nullopt` if the parser is exhausted.
  //
  // `buffer` becomes the storage of the returned batch (its contents are
  // discarded), so that a caller can pass back a batch it has consumed and
  // thus reuse its capacity instead of having a fresh buffer grown for every
  // batch. It is only an optimization: passing no buffer at all (see the
  // overload below) is always correct, and a parser may ignore it (see
  // `RdfMultifileParser`). On `nullopt` the buffer is not returned.
  //
  // NOTE: The parsers that are used for the index building (currently only the
  // `RdfMultifileParser`) have to support concurrent calls to this function,
  // because the index builder pulls the batches from several threads (see
  // `IndexImpl::buildPartialVocabularies`).
  virtual std::optional<std::vector<TurtleTriple>> getBatch(
      std::vector<TurtleTriple> buffer) = 0;

  // The same for callers that have no buffer to reuse.
  std::optional<std::vector<TurtleTriple>> getBatch() { return getBatch({}); }

 protected:
  const auto& encodedIriManager() const { return *encodedIriManager_; }
};

// The "header" of an RDF file: the prefixes and the base IRI that are declared
// at its beginning. The parallel parser parses this once up front and then
// transfers it to each of the workers that parse the actual triples.
struct RdfParserHeader {
  ad_utility::HashMap<std::string, TripleComponent::Iri> prefixMap_;
  std::optional<qlever::util::ParsedIri> baseIri_;
};

/**
 * @brief The actual parser class
 *
 * If TokenizerCtre is used as a Tokenizer, a relaxed parsing mode is applied,
 * that does not quite fulfill the SPARQL standard. This means that:
 * - IRIS  of any kind (prefixed or not) must be limited to the ascii range
 * - Prefixed names (like prefix:suffix) may not include escape sequences
 *
 * These relaxations currently allow for fast parsing of Wikidata but might fail
 * on other knowledge bases, so this should be used with caution.
 * @tparam Tokenizer_T
 */
template <class Tokenizer_T>
class TurtleParser : public RdfParserBase {
 public:
  using ParseException = ::ParseException;

  // Get the result of the single rule that was parsed most recently. Used for
  // testing.
  const TripleComponent& getLastParseResult() const { return lastParseResult_; }

  // Get the currently buffered triples. Used for testing.
  const std::vector<TurtleTriple>& getTriples() const { return triples_; }

  // Convert the content of a literal and its datatype to TripleComponent. In
  // particular this also handles the cases where the datatype indicates that
  // the value can be encoded directly into the ID (for example a `typeIri` of
  // `xsd:integer` will cause the `normalizedLiteralContent` to be parsed as an
  // integer).
  static TripleComponent literalAndDatatypeToTripleComponent(
      std::string_view normalizedLiteralContent,
      const TripleComponent::Iri& typeIri,
      const EncodedIriManager& encodedIriManager);

 private:
  // Impl of the method above, also used in rdfLiteral parsing. Stores the
  // result in `lastParseResult_`. The `literal` (which must not have a datatype
  // or language tag yet) is taken by value so that it can be reused for the
  // result instead of being rebuilt.
  void literalAndDatatypeToTripleComponentImpl(
      TripleComponent::Literal literal, const TripleComponent::Iri& typeIri);

  static constexpr std::array<const char*, 12> integerDatatypes_ = {
      XSD_INT_TYPE,
      XSD_INTEGER_TYPE,
      XSD_NON_POSITIVE_INTEGER_TYPE,
      XSD_NEGATIVE_INTEGER_TYPE,
      XSD_LONG_TYPE,
      XSD_SHORT_TYPE,
      XSD_BYTE_TYPE,
      XSD_NON_NEGATIVE_INTEGER_TYPE,
      XSD_UNSIGNED_LONG_TYPE,
      XSD_UNSIGNED_INT_TYPE,
      XSD_UNSIGNED_SHORT_TYPE,
      XSD_POSITIVE_INTEGER_TYPE};

  static constexpr std::array<const char*, 3> floatDatatypes_ = {
      XSD_DECIMAL_TYPE, XSD_DOUBLE_TYPE, XSD_FLOAT_TYPE};

  // Helper function to raise an exception in response to BASE or PREFIX
  // mismatches during parallel parsing.
  [[noreturn]] void raiseDisallowedPrefixOrBaseError() const;

  // Set the prefix IRI for the given key. If `prefixAndBaseDisabled_`
  // is true, throw an error if this would change the mapping, which is illegal
  // during parallel parsing.
  void setPrefixOrThrow(const std::string& key,
                        const ad_utility::triple_component::Iri& prefix);

  // Set the base IRI for the given key. If `prefixAndBaseDisabled_`
  // is true, throw an error if this would change the mapping, which is illegal
  // during parallel parsing.
  void setBaseIriOrThrow(const ad_utility::triple_component::Iri& iri);

 protected:
  // Data members.

  // Stores the triples that have been parsed but not retrieved yet.
  std::vector<TurtleTriple> triples_;

  // If this is set, there is nothing else to parse and we will only
  // retrieve what is left in our tripleBuffer.
  bool isParserExhausted_ = false;

  // The tokenizer.
  Tokenizer_T tok_{std::string_view("")};

  // The result of the last successful call to a parsing function (a function
  // named after a (non-)terminal of the Turtle grammar). We are using
  // `TripleComponent` since it can hold any parsing result, not only objects.
  TripleComponent lastParseResult_;

  // The raw text of the terminal that was parsed most recently (for example
  // `12.3` or `@en`). For a prefixed name, this is only the local name, the
  // prefix is stored in `activePrefix_`. Functions that need the text read it
  // immediately after parsing the terminal.
  std::string lastToken_;

  // The prefixes and the base IRI that were declared in the input (see
  // `RdfParserHeader`).
  RdfParserHeader header_;

  // Access the prefixes and the base IRI that are stored in the header.
  ad_utility::HashMap<std::string, TripleComponent::Iri>& prefixMap() {
    return header_.prefixMap_;
  }

  std::optional<qlever::util::ParsedIri>& baseIri() { return header_.baseIri_; }

  // There are turtle constructs that reuse prefixes, subjects and predicates
  // so we have to save the last seen ones.
  std::string activePrefix_;
  TripleComponent activeSubject_;
  TripleComponent activePredicate_;
  TripleComponent defaultGraphIri_ = qlever::specialIds().at(DEFAULT_GRAPH_IRI);
  size_t numBlankNodes_ = 0;

  // Number of nested `tripleTerm()` calls currently parsing a term.
  size_t tripleTermDepth_ = 0;

  bool currentTripleIgnoredBecauseOfInvalidLiteral_ = false;

  // Make sure that each blank nodes is unique, even across different parser
  // instances.
  static inline std::atomic<size_t> numParsers_ = 0;
  size_t blankNodePrefix_ = numParsers_.fetch_add(1);

  // Prefix for user-specified blank node labels. For parallel parsing of the
  // same file, this should be the same across all sub-parsers, while
  // blankNodePrefix_ should be unique per parser.
  size_t fileBlankNodePrefix_ = blankNodePrefix_;

  // Used to restrict a worker for the parallel turtle parser to a simpler
  // grammar that can be parsed in parallel. This disallows re-definitions of
  // @base and @prefix as well as usage of multiline literals.
  bool useSimplifiedGrammar_ = false;

 public:
  explicit TurtleParser(const EncodedIriManager* encodedIriManager,
                        RdfParserSettings settings = {})
      : RdfParserBase{encodedIriManager, settings} {}
  explicit TurtleParser(const EncodedIriManager* encodedIriManager,
                        TripleComponent defaultGraphIri,
                        RdfParserSettings settings = {})
      : RdfParserBase{encodedIriManager, settings},
        defaultGraphIri_{std::move(defaultGraphIri)} {}
  TurtleParser(TurtleParser&& rhs) noexcept = default;
  TurtleParser& operator=(TurtleParser&& rhs) noexcept = default;

 protected:
  // clear all the parser's state to the initial values.
  void clear();

  // the following functions refer to the nonterminals of the turtle grammar
  // a return value of true means that the nonterminal could be parsed and that
  // the parser's internal state has been updated accordingly.
  // A return value of false means that the nonterminal could NOT be parsed
  // but that nothing has been changed in the parser's state (the LL1 lookup has
  // failed in this case). In all other cases a ParseException is thrown because
  // the LL1 property was violated.
  void turtleDoc() {
    while (statement()) {
    }
  }

  virtual bool statement();

  // Log error message (with parse position) and throw parse exception.
  [[noreturn]] void raise(std::string_view error_message) const;

  // Throw an exception or simply ignore the current triple, depending on the
  // setting of `settings().invalidLiteralsAreSkipped_`.
  void raiseOrIgnoreTriple(std::string_view errorMessage);

 protected:
  /* private Member Functions */

  bool directive();
  bool prefixID();
  bool base();
  bool sparqlPrefix();
  bool sparqlBase();
  bool triples();
  bool subject();
  bool predicateObjectList();
  bool blankNodePropertyList();
  bool objectList();
  bool object();
  // Parse the triple-term grammar rules without asserting embedded triples.
  // `syntax` selects the Turtle or stricter N-Triples/N-Quads component rules.
  bool tripleTerm(TripleTermSyntax syntax);
  bool ttSubject(TripleTermSyntax syntax);
  bool ttObject(TripleTermSyntax syntax);
  bool verb();
  bool predicateSpecialA();
  bool predicate();

  bool iri();
  bool blankNode();
  bool collection();
  bool literal();
  // The `Impl` indirection is for easier testing in `RdfParserTest.cpp`
  bool rdfLiteralImpl(bool allowMultilineStrings);
  bool rdfLiteral() {
    // Turtle allows for multiline strings.
    return rdfLiteralImpl(!useSimplifiedGrammar_);
  }
  bool numericLiteral();
  bool booleanLiteral();
  bool prefixedName();
  // The `Impl` indirection is for easier testing in `RdfParserTest.cpp`
  bool stringParseImpl(bool allowMultilineStrings);
  bool stringParse() { return stringParseImpl(!useSimplifiedGrammar_); }

  // Terminal symbols from the grammar
  // Behavior of the functions is similar to the nonterminals (see above)
  bool iriref();
  bool integer();
  bool decimal();
  // The grammar rule is called "double" but this is a reserved name in C++.
  bool doubleParse();

  // Two helper functions for the actual conversion from strings to numbers.
  void parseDoubleConstant(std::string_view input);
  void parseIntegerConstant(std::string_view input);

  // This version only works if no escape sequences were used.
  bool pnameLnRelaxed();

  // __________________________________________________________________________
  bool pnameNS();

  // __________________________________________________________________________
  bool langtag() { return parseTerminal<TurtleTokenId::Langtag>(); }
  bool blankNodeLabel();

  bool anon();

  // Skip a given regex without parsing it
  template <TurtleTokenId reg>
  bool skip() {
    tok_.skipWhitespaceAndComments();
    return tok_.template skip<reg>();
  }

  // if the prefix of the current input position matches the regex argument,
  // put the matching prefix into `lastToken_`, move the input position
  // forward by the length of the match and return true else return false and do
  // not change the parser's state
  template <TurtleTokenId terminal, bool SkipWhitespaceBefore = true>
  bool parseTerminal();

  // ______________________________________________________________________________________
  void emitTriple();

  // Enforce that the argument is true: if it is false, a parse Exception is
  // thrown this helps formulating the LL1 property in easily readable code
  bool check(bool result) const;

  // Reject a triple term where the grammar does not allow one.
  void rejectTripleTermInNonObjectPosition();

  // Parse a predicate into `lastParseResult_` without changing
  // `activePredicate_`.
  bool verbImpl();

  // map a turtle prefix to its expanded form. Throws if the prefix was not
  // properly registered before
  // Look up the IRI that the given `prefix` was bound to by a `PREFIX` or
  // `@prefix` declaration. Raises if the prefix was not declared. The result is
  // a reference into the prefix map, which stays valid until the map changes.
  const TripleComponent::Iri& expandPrefix(const std::string& prefix);

  // Create a new, unused, unique blank node.
  BlankNode createAnonNode();

 public:
  // To get consistent blank node labels when testing, we need to manually set
  // the prefix. This function is named `...ForTesting` so you really shouldn't
  // use it in the actual QLever code.
  void setBlankNodePrefixOnlyForTesting(size_t id) {
    blankNodePrefix_ = id;
    fileBlankNodePrefix_ = id;
  }

  // Set the file-level blank node prefix. This is used by parallel parsers
  // to ensure that user-specified blank node labels have the same ID across
  // all sub-parsers of the same file.
  void setFileBlankNodePrefix(size_t id) { fileBlankNodePrefix_ = id; }

  // Use `buffer` as the storage for the triples that are parsed next, so that
  // its capacity is reused instead of growing a fresh buffer (see
  // `RdfParserBase::getBatch`). `buffer` is cleared first, and the current
  // buffer of this parser has to be empty, so that no triples are lost.
  void setTripleBuffer(std::vector<TurtleTriple> buffer) {
    AD_CORRECTNESS_CHECK(triples_.empty());
    buffer.clear();
    triples_ = std::move(buffer);
  }

  // Draw the next blank node prefix. Every parser instance implicitly draws one
  // of these, the parallel parser additionally draws the prefix that it shares
  // with all of its sub-parsers (see `setFileBlankNodePrefix`).
  static size_t nextBlankNodePrefix() { return numParsers_.fetch_add(1); }

  // Access the header (see `RdfParserHeader`) of this parser. This is used
  // by the parallel parser to set up its worker parsers.
  RdfParserHeader& header() { return header_; }

 protected:
  FRIEND_TEST(RdfParserTest, prefixedName);
  FRIEND_TEST(RdfParserTest, prefixID);
  FRIEND_TEST(RdfParserTest, stringParse);
  FRIEND_TEST(RdfParserTest, rdfLiteral);
  FRIEND_TEST(RdfParserTest, predicate);
  FRIEND_TEST(RdfParserTest, predicateObjectList);
  FRIEND_TEST(RdfParserTest, objectList);
  FRIEND_TEST(RdfParserTest, object);
  FRIEND_TEST(RdfParserTest, base);
  FRIEND_TEST(RdfParserTest, sparqlBase);
  FRIEND_TEST(RdfParserTest, blankNode);
  FRIEND_TEST(RdfParserTest, blankNodesUniqueAcrossFiles);
  FRIEND_TEST(RdfParserTest, blankNodePropertyList);
  FRIEND_TEST(RdfParserTest, numericLiteral);
  FRIEND_TEST(RdfParserTest, booleanLiteral);
  FRIEND_TEST(RdfParserTest, booleanLiteralLongForm);
  FRIEND_TEST(RdfParserTest, collection);
  FRIEND_TEST(RdfParserTest, iriref);
  FRIEND_TEST(RdfParserTest, irirefWithBase);
  FRIEND_TEST(RdfParserTest, specialPredicateA);
  FRIEND_TEST(RdfParserTest, EncodedIriManagerUsage);
  FRIEND_TEST(RdfParserTest, EncodedIriManagerPrefixedNames);
};

template <class Tokenizer_T>
class NQuadParser : public TurtleParser<Tokenizer_T> {
  TripleComponent defaultGraphId_ = qlever::specialIds().at(DEFAULT_GRAPH_IRI);
  TripleComponent activeObject_;
  TripleComponent activeGraphLabel_;
  using Base = TurtleParser<Tokenizer_T>;

 public:
  explicit NQuadParser(const EncodedIriManager* ev,
                       RdfParserSettings settings = {})
      : Base{ev, settings} {}
  explicit NQuadParser(const EncodedIriManager* ev,
                       TripleComponent defaultGraphId,
                       RdfParserSettings settings = {})
      : Base{ev, settings}, defaultGraphId_{std::move(defaultGraphId)} {}

 protected:
  bool statement() override;

 private:
  bool nQuadSubject();
  bool nQuadPredicate();
  bool nQuadObject();
  bool nQuadGraphLabel();
  bool nQuadLiteral();
};

// Parser supporting the TriG format: https://www.w3.org/TR/trig/. This allows
// assigning different graphs to triples, similar to N-Quads, but keeping the
// Turtle syntax.
template <class Tokenizer_T>
class TriGParser : public TurtleParser<Tokenizer_T> {
  using Base = TurtleParser<Tokenizer_T>;

 public:
  using Base::Base;

 protected:
  bool statement() override;

 private:
  bool block();
  bool labelOrSubject();
  bool wrappedGraph();
  bool triplesOrGraph();
  bool namedGraph();

  // Switch `defaultGraphIri_` to `newGraph`, and return a scope guard that
  // restores the previous value when it is destroyed - including if an
  // exception unwinds through the caller, e.g. because the parser's buffer
  // ends mid-block (see `RdfStreamParser::resetStateAndRead`).
  [[nodiscard]] auto switchDefaultGraph(TripleComponent&& newGraph) {
    auto savedGraph = std::move(this->defaultGraphIri_);
    this->defaultGraphIri_ = std::move(newGraph);
    absl::Cleanup restoreGraph = [this, savedGraph =
                                            std::move(savedGraph)]() mutable {
      this->defaultGraphIri_ = std::move(savedGraph);
    };
    return restoreGraph;
  }
};

/**
 * Parses turtle from std::string. Used to perform unit tests for
 * the different parser rules
 */
CPP_template(typename Parser)(
    requires ql::concepts::derived_from<Parser, RdfParserBase>)
class RdfStringParser : public Parser {
 public:
  using Parser::baseIri;
  using Parser::prefixMap;
  explicit RdfStringParser(const EncodedIriManager* encodedIriManager,
                           RdfParserSettings settings = {})
      : Parser{encodedIriManager, settings} {}
  explicit RdfStringParser(const EncodedIriManager* encodedIriManager,
                           TripleComponent defaultGraph,
                           RdfParserSettings settings = {})
      : Parser{encodedIriManager, std::move(defaultGraph), settings} {}
  using Parser::getBatch;
  std::optional<std::vector<TurtleTriple>> getBatch(
      [[maybe_unused]] std::vector<TurtleTriple> buffer) override {
    throw std::runtime_error(
        "RdfStringParser doesn't support calls to getBatch. Only use "
        "parseUtf8String() for unit tests\n");
  }

  size_t getParsePosition() const override {
    return positionOffset_ + tmpToParse_.size() - this->tok_.data().size();
  }

  // Load a string object directly to the buffer allows easier testing without a
  // file object.
  void parseUtf8String(const std::string& toParse) {
    setInputStream(toParse);
    this->turtleDoc();
  }

  // Parse all Triples (no prefix declarations etc. allowed) and return them.
  auto parseAndReturnAllTriples() {
    // Actually parse
    this->turtleDoc();
    auto d = this->tok_.view();
    if (!d.empty()) {
      this->raise(absl::StrCat(
          "Parsing failed before end of input, remaining bytes: ", d.size()));
    }
    return std::move(this->triples_);
  }

  // Parse all triples of `content` (see `parseAndReturnAllTriples`) with a
  // fresh parser that uses the `encodedIriManager` and the `settings`, and
  // return them. If an `inputName` is given, it appears in the messages of
  // parse errors (see `RdfParserBase::setInputName`).
  // The `initialBaseIri` is the base IRI until the `content` declares its own.
  static std::vector<TurtleTriple> parseTriplesFromString(
      std::string_view content, const EncodedIriManager* encodedIriManager,
      RdfParserSettings settings = {},
      std::optional<std::string> inputName = std::nullopt,
      std::optional<qlever::util::ParsedIri> initialBaseIri = std::nullopt) {
    return parseTriplesFromString(
        qlever::parser::ByteBlock(content.begin(), content.end()),
        encodedIriManager, settings, std::move(inputName),
        std::move(initialBaseIri));
  }

  // Same as above, but take ownership of the `content` instead of copying it.
  static std::vector<TurtleTriple> parseTriplesFromString(
      qlever::parser::ByteBlock&& content,
      const EncodedIriManager* encodedIriManager,
      RdfParserSettings settings = {},
      std::optional<std::string> inputName = std::nullopt,
      std::optional<qlever::util::ParsedIri> initialBaseIri = std::nullopt) {
    RdfStringParser parser{encodedIriManager, settings};
    if (inputName.has_value()) {
      parser.setInputName(std::move(inputName.value()));
    }
    parser.header().baseIri_ = std::move(initialBaseIri);
    parser.setInputStream(std::move(content));
    return parser.parseAndReturnAllTriples();
  }

  // Parse only a single object.
  static TripleComponent parseTripleObject(std::string_view objectString) {
    // TODO<joka921> Make it possible to use an optional here.
    EncodedIriManager encodedIriManager;
    RdfStringParser parser{&encodedIriManager};
    parser.setInputStream(objectString);
    parser.object();
    AD_CONTRACT_CHECK(parser.triples_.size() == 1);
    return std::move(parser.triples_[0].object_);
  }

  std::string_view getUnparsedRemainder() const { return this->tok_.view(); }

  // Parse directive and return true if a directive was found.
  bool parseDirectiveManually() { return this->directive(); }

  // Add `offset` to every parse position that this parser reports (see
  // `getParsePosition`). It is the offset of the input of this parser within
  // the file it was taken from, so that a parser that only sees a single block
  // of a file still reports file-absolute positions in its error messages.
  void setPositionOffset(size_t offset) { positionOffset_ = offset; }

 private:
  // The complete input to this parser.
  qlever::parser::ByteBlock tmpToParse_;

  // The offset of `tmpToParse_` within the file it was taken from, see
  // `setPositionOffset`.
  size_t positionOffset_ = 0;

 public:
  // testing interface for reusing a parser
  // only specifies the tokenizers input stream.
  // Does not alter the tokenizers state
  void setInputStream(std::string_view toParse) {
    tmpToParse_.clear();
    tmpToParse_.reserve(toParse.size());
    tmpToParse_.insert(tmpToParse_.end(), toParse.begin(), toParse.end());
    this->tok_.reset(tmpToParse_.data(), tmpToParse_.size());
  }

  // __________________________________________________________
  void setInputStream(qlever::parser::ByteBlock&& toParse) {
    tmpToParse_ = std::move(toParse);
    this->tok_.reset(tmpToParse_.data(), tmpToParse_.size());
  }

  // Testing interface, only works when parsing from a UTF-8 string.
  // Return the current position of the tokenizer in the input string.
  // Can be used to test if the advancing of the tokenizer works as expected.
  size_t getPosition() const {
    return this->tok_.data().data() - tmpToParse_.data();
  }

  // Disable use of @base, @prefix and multiline string literals for turtle
  // parsers during parallel parsing.
  void useSimplifiedGrammar() { this->useSimplifiedGrammar_ = true; }

  FRIEND_TEST(RdfParserTest, prefixedName);
  FRIEND_TEST(RdfParserTest, prefixID);
  FRIEND_TEST(RdfParserTest, stringParse);
  FRIEND_TEST(RdfParserTest, rdfLiteral);
  FRIEND_TEST(RdfParserTest, predicateObjectList);
  FRIEND_TEST(RdfParserTest, objectList);
  FRIEND_TEST(RdfParserTest, object);
  FRIEND_TEST(RdfParserTest, blankNode);
  FRIEND_TEST(RdfParserTest, blankNodePropertyList);
  FRIEND_TEST(RdfParserTest, DateLiterals);
  FRIEND_TEST(RdfParserTest, DayTimeDurationLiterals);
};

/**
 * This class is a TurtleParser that always assumes that
 * its input file is an uncompressed .ttl file that will be read in
 * chunks. Input file can also be a stream like stdin.
 */
template <typename Parser>
class RdfStreamParser : public Parser {
  // struct that can store the state of a parser
  // the previously extracted triples are not stored
  // but only the number of triples that were already present
  // before the backup
  struct TurtleParserBackupState {
    size_t numBlankNodes_ = 0;
    size_t numTriples_;
    const char* tokenizerPosition_;
    size_t tokenizerSize_;
  };

 public:
  // Construct a parser that reads from an `InputFileSpecification`. The parser
  // creates its own I/O thread and `AsyncBlockSource` internally. The
  // `blocksize` parameter controls the size of the underlying I/O block buffer.
  explicit RdfStreamParser(const qlever::InputFileSpecification& spec,
                           ad_utility::MemorySize blocksize,
                           const EncodedIriManager* ev,
                           TripleComponent defaultGraphIri =
                               qlever::specialIds().at(DEFAULT_GRAPH_IRI),
                           RdfParserSettings settings = {})
      : Parser{ev, std::move(defaultGraphIri), settings} {
    initialize(spec, blocksize);
  }

  using Parser::getBatch;
  // Return the triples that were parsed since the last call, at most
  // `PARSER_MIN_TRIPLES_AT_ONCE` of them. `buffer` becomes the storage of the
  // returned batch, see `RdfParserBase::getBatch`.
  std::optional<std::vector<TurtleTriple>> getBatch(
      std::vector<TurtleTriple> buffer) override;

  void initialize(const qlever::InputFileSpecification& spec,
                  ad_utility::MemorySize blocksize);

  size_t getParsePosition() const override {
    return numBytesBeforeCurrentBatch_ + (tok_.data().data() - byteVec_.data());
  }

 private:
  using Parser::isParserExhausted_;
  using Parser::tok_;
  using Parser::triples_;

  // Backup the current state of the turtle parser to a
  // `TurtleParserBackupState` object. This can be used e.g. when parsing from
  // a compressed input and the currently uncompressed buffer is not sufficient
  // to parse the next expression.
  TurtleParserBackupState backupState() const;

  // Reset the parser to the state indicated by the argument
  // Must be called on the same parser object that was used to create the backup
  // state (the actual triples are not backed up)
  bool resetStateAndRead(TurtleParserBackupState* state);

  // Stores the current batch of bytes we have to parse. Might end in the
  // middle of a statement or even a multibyte UTF-8 character, that's why we
  // need the `backupState()` and `resetStateAndRead()` methods.
  qlever::parser::ByteBlock byteVec_;

  // That many bytes were already parsed before dealing with the current batch
  // in member `byteVec_`.
  size_t numBytesBeforeCurrentBatch_ = 0;

  std::optional<qlever::parser::AsyncFileBlockDriver> driver_;
};

// The state that all the workers of `RdfAsyncParallelParser` (see
// `RdfAsyncParallelParser.h`) share, plus the operations that need it.
//
// The state consists of the header of the input file (see `RdfParserHeader`),
// the file-level blank node prefix that all workers share, and the part of the
// first block that is left over after the header (see `parseHeaderStep`).
template <typename Parser>
class RdfParallelParsingState {
 private:
  const EncodedIriManager* encodedIriManager_;
  TripleComponent defaultGraphIri_;

  // The header of the input file, parsed once by `parseHeaderStep` and then set
  // on each of the worker parsers by `parseBatch`.
  RdfParserHeader header_;

  // The number of bytes that the header occupies, counted by `parseHeaderStep`.
  size_t numBytesInHeader_ = 0;

  // The blank node prefix that all the workers for this file share, such that
  // user-specified blank node labels get the same ID across batches.
  size_t fileBlankNodePrefix_ = Parser::nextBlankNodePrefix();

  // The part of the first block that is left over after the header, see
  // `parseHeaderStep` and `takeRemainderFromInitialization`.
  qlever::parser::ByteBlock remainderFromInitialization_;
  std::atomic_bool remainderWasTaken_{false};

  // The parser that parses the leading declarations. It has to live across
  // several calls to `parseHeaderStep`, because the declarations may be spread
  // over several blocks. It is reset as soon as the header is complete.
  std::optional<RdfStringParser<Parser>> declarationParser_;

  // The settings that are applied to each of the worker parsers by
  // `parseBatch`.
  RdfParserSettings settings_;

  // The name of the input file, which is set on every parser that is created
  // here, so that its error messages name the file (see
  // `RdfParserBase::setInputName`).
  std::string inputName_;

 public:
  // The `initialBaseIri` is the base IRI until the input declares its own
  // (see `initialBaseIriFromSpec`).
  RdfParallelParsingState(
      const EncodedIriManager* encodedIriManager,
      TripleComponent defaultGraphIri, std::string inputName,
      RdfParserSettings settings = {},
      std::optional<qlever::util::ParsedIri> initialBaseIri = std::nullopt)
      : encodedIriManager_{encodedIriManager},
        defaultGraphIri_{std::move(defaultGraphIri)},
        settings_{settings},
        inputName_{std::move(inputName)} {
    header_.baseIri_ = std::move(initialBaseIri);
  }

  // Parse the leading `@base`/`@prefix` declarations of the input. Feed the
  // blocks of the input one by one (`nullopt` meaning the end of the input);
  // return `true` as long as another block is needed, and `false` once the
  // header is complete and `takeRemainderFromInitialization` may be called.
  // Store the header in `header_` and whatever is left of the last block for
  // `takeRemainderFromInitialization`.
  //
  // NOTE: This is the only function that writes the shared state, and it is
  // not thread-safe. The sequence of calls has to be finished before any
  // worker calls `parseBatch`.
  bool parseHeaderStep(std::optional<qlever::parser::ByteBlock> block);

  // The number of bytes of the input that the header occupies, and hence the
  // offset of the block that `takeRemainderFromInitialization` hands out. Only
  // valid once `parseHeaderStep` has reported the header to be complete.
  size_t numBytesInHeader() const { return numBytesInHeader_; }

  // Hand out the block remainder that `parseHeaderStep` has left over. The
  // first caller becomes its sole owner, every subsequent call returns
  // `nullopt`, so that the block is parsed exactly once.
  //
  // This is thread-safe: the atomic `exchange` on `remainderWasTaken_`
  // guarantees that exactly one of several concurrent callers sees it as
  // `false`, and only that caller touches `remainderFromInitialization_` at
  // all.
  std::optional<qlever::parser::ByteBlock> takeRemainderFromInitialization() {
    if (remainderWasTaken_.exchange(true)) {
      return std::nullopt;
    }
    return std::move(remainderFromInitialization_);
  }

  // Parse a single `batch` of raw bytes into triples, using a fresh worker
  // parser that is set up from the shared state. `positionOffset` is the offset
  // of `batch` within the input file and is only used to make the positions in
  // error messages file-absolute. `buffer` becomes the storage of the returned
  // triples, see `RdfParserBase::getBatch`. Throw on a parse error.
  //
  // This is thread-safe (and hence `const`): it only reads the shared state
  // and each call has its own worker parser, so arbitrarily many calls may run
  // concurrently. This requires that `parseHeaderStep`, which writes that
  // state, has already reported the header to be complete.
  std::vector<TurtleTriple> parseBatch(qlever::parser::ByteBlock batch,
                                       size_t positionOffset,
                                       std::vector<TurtleTriple> buffer) const;
};

// Compute the default graph for `spec`: the explicit `spec.defaultGraph_` if
// set, otherwise the global default graph. Shared by
// `makeStreamParserForSingleFile` (used by `RdfMultifileParser`) and
// `RdfAsyncMultifileParser`.
TripleComponent defaultGraphFromSpec(
    const qlever::InputFileSpecification& spec);

// Return the initial base IRI of `spec` (see
// `InputFileSpecification::baseIri_`), or `std::nullopt` if it has none. Throw
// if it is not absolute. Used by all the parsers that parse an
// `InputFileSpecification`.
std::optional<qlever::util::ParsedIri> initialBaseIriFromSpec(
    const qlever::InputFileSpecification& spec);

// This class is an RDF parser that parses multiple files in parallel. Each
// file is specified by an  `InputFileSpecification`. A single file is always
// parsed serially (by an `RdfStreamParser`); parsing a single file in parallel
// is only available in the asynchronous `RdfAsyncMultifileParser`. A file that
// has `parseInParallel_` set is therefore parsed serially anyway, and the
// parser logs a warning that names that file.
class RdfMultifileParser : public RdfParserBase {
 public:
  // Construct the parser from a type-erased input range of file specifications
  // and eagerly start parsing them on background threads. The `settings` are
  // applied to the parser of every file; in particular,
  // `settings.useRelaxedParsing_` selects the tokenizer for all files. They
  // are only read by the parsing threads, and never modified after
  // construction.
  RdfMultifileParser(
      ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
      const EncodedIriManager* encodedIriManager,
      ad_utility::MemorySize bufferSize = DEFAULT_PARSER_BUFFER_SIZE,
      RdfParserSettings settings = {});

  // Retrieve the next batch of triples, or `nullopt` if there are no more
  // batches. There is no guarantee about the order in which batches from
  // different input files are returned, but each batch belongs to a distinct
  // input file.
  //
  // NOTE: `buffer` is ignored, because the batches are parsed on other threads
  // (see the class comment), which this call cannot reach.
  std::optional<std::vector<TurtleTriple>> getBatch(
      std::vector<TurtleTriple> buffer) override;
  using RdfParserBase::getBatch;

  size_t getParsePosition() const override {
    // TODO: This function is used for better error messages, but we currently
    // have no good way to implement it for this parser. Further analyze this.
    return 0;
  }

  // The destructor has to clean up all the parallel structures that might be
  // still running in the background, especially when it is called before the
  // parsing has finished (e.g. in case of an exception in the code that uses
  // the parser).
  ~RdfMultifileParser() override;

 private:
  // The buffer for the finished batches.
  ad_utility::data_structures::ThreadSafeQueue<std::vector<TurtleTriple>>
      finishedBatchQueue_{10};

  // This queue manages its own worker threads. Each task consists of a single
  // file that is to be parsed. The parsed results are then pushed to the
  // `finishedBatchQueue_` above. Note: It is important, that the
  // `parsingQueue_` is declared *after* the `finishedBatchQueue_`, s.t. when
  // destroying the parser, the threads from the `parsingQueue_` are all joined
  // before the `finishedBatchQueue_` (which they are using!) is destroyed.
  ad_utility::TaskQueue<false> parsingQueue_{QUEUE_SIZE_BEFORE_PARALLEL_PARSING,
                                             NUM_PARALLEL_PARSER_THREADS};

  // A thread that feeds the file specifications to the actual parser threads.
  ad_utility::JThread feederThread_;

  // Parse a single file and push all resulting triple batches (and any
  // exception) into `finishedBatchQueue_`.
  void parseFileAndPushBatches(const qlever::InputFileSpecification& file,
                               ad_utility::MemorySize bufferSize);
};

#endif  // QLEVER_SRC_PARSER_RDFPARSER_H
