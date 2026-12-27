// Copyright 2014 - 2026 The QLever Authors, in particular:
//
// 2014 - 2017 Björn Buchhold <buchhold@informatik.uni-freiburg.de>, UFR
// 2014 - 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2018 - 2026 Johannes Kalmbach <kalmbach@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_GLOBAL_CONSTANTS_H
#define QLEVER_SRC_GLOBAL_CONSTANTS_H

#include <chrono>
#include <stdexcept>
#include <string>
#include <string_view>

#include "util/StringUtils.h"
#include "util/memorySize/MemorySize.h"

// For access to `memorySize` literals.
using namespace ad_utility::memory_literals;

constexpr inline ad_utility::MemorySize DEFAULT_MEMORY_LIMIT_INDEX_BUILDING =
    5_GB;
constexpr inline ad_utility::MemorySize DEFAULT_PARSER_BUFFER_SIZE = 10_MB;
// Maximum recursive nesting of RDF 1.2 triple terms accepted by the RDF parser.
constexpr inline size_t MAX_TRIPLE_TERM_NESTING_DEPTH = 128;

// The following limits bound the depth of the recursion when a SPARQL query
// or update is parsed, planned, and executed. Without them, a deeply nested or
// very long request overflows the stack of its thread, which crashes the
// process. A request that exceeds a limit is rejected with an error message.
//
// Maximum nesting depth of group graph patterns, expressions, property paths,
// blank node property lists, collections, and triple terms, counted together
// (see `NestingLimitListener`).
constexpr inline size_t MAX_SPARQL_NESTING_DEPTH = 200;
// Maximum number of subjects (triples separated by `.`) in one block of
// triples of a graph pattern or of a `CONSTRUCT` template. The grammar rules
// for these blocks are recursive, with one level for each subject.
constexpr inline size_t MAX_SPARQL_TRIPLES_PER_BLOCK = 2000;
// Maximum number of operands of chains of binary operators (`||`, `&&`, `+`,
// `-`, `*`, `/`), added up over the chains that are nested in each other. Such
// a chain becomes a tree with one level for each operand.
constexpr inline size_t MAX_SPARQL_OPERANDS_ON_EXPRESSION_PATH = 2000;
// Maximum depth of a `QueryExecutionTree`. The computation of a result needs
// about 8 kB of stack for each level.
constexpr inline size_t MAX_QUERY_EXECUTION_TREE_DEPTH = 1000;
// A language filter is only turned into a property path with one alternative
// for each language or into a `UNION` with one operand for each language
// (both become trees with one level for each language), when it has at most
// this many languages.
constexpr inline size_t MAX_LANGUAGES_FOR_LANGUAGE_FILTER_OPTIMIZATION = 200;
// The stack size of the threads of the server. The limits above are chosen
// such that the recursion needs only a fraction of this size. The memory of a
// stack is only used when it is touched, so a large value costs nothing.
constexpr inline ad_utility::MemorySize SERVER_THREAD_STACK_SIZE = 64_MB;

constexpr inline ad_utility::MemorySize DEFAULT_MEM_FOR_QUERIES = 4_GB;

constexpr inline uint64_t MAX_NOF_ROWS_IN_RESULT = 1'000'000;
constexpr inline size_t MIN_WORD_PREFIX_SIZE = 4;
constexpr inline char PREFIX_CHAR = '*';

constexpr inline size_t BUFFER_SIZE_DOCSFILE_LINE = 100'000'000;

constexpr inline size_t TEXT_PREDICATE_CARDINALITY_ESTIMATE = 1'000'000'000;

// The size estimate of a join is multiplied by this factor to account for the
// typical overestimation of the result size.
constexpr inline double JOIN_SIZE_ESTIMATE_CORRECTION_FACTOR = 0.7;

constexpr inline size_t GALLOP_THRESHOLD = 1000;

// Batching parameters for `VocabularyOnDisk::scanAll`, which reads the whole
// vocabulary sequentially in two nested batches (one large read each), instead
// of two small `pread`s per word.
// The maximum number of words whose offsets are read into memory at once (they
// are small: 8 bytes per word). Chosen to comfortably fit within
// `VOCABULARY_SCAN_MAX_WORD_DATA_PER_BATCH` for regular datasets.
constexpr inline size_t VOCABULARY_SCAN_MAX_WORDS_PER_BATCH = 10'000;
// The maximum number of bytes of word data read into memory at once. If a
// single word is larger than this, that word alone is read and the limit is
// necessarily exceeded (a word must not be split).
constexpr inline ad_utility::MemorySize
    VOCABULARY_SCAN_MAX_WORD_DATA_PER_BATCH = 10_MB;

// Read-ahead of `VocabularyOnDisk::operator[]`: when a thread looks up words
// (nearly) sequentially, the following words are read together with the
// requested one and cached (one window per thread).
//
// A lookup is considered to be sequential if it is at most this many words
// after the previous lookup of the same thread in the same vocabulary.
constexpr inline size_t VOCABULARY_READ_AHEAD_MAX_GAP = 64;
// The window of the read-ahead starts with one word and doubles with every
// sequential lookup that is not in it, up to this many words (8 bytes of offset
// each).
constexpr inline size_t VOCABULARY_READ_AHEAD_MAX_WORDS = 4096;
// The maximum size of the word data in a window, which bounds the memory per
// thread.
constexpr inline ad_utility::MemorySize VOCABULARY_READ_AHEAD_MAX_WORD_DATA =
    1_MB;

constexpr inline char QLEVER_INTERNAL_PREFIX_NAME[] = "ql";
constexpr inline std::string_view QLEVER_INTERNAL_PREFIX_URL =
    "http://qlever.cs.uni-freiburg.de/builtin-functions/";

// Make a QLever-internal IRI from `QL_INTERNAL_PREFIX_URL` by appending the
// concatenation of the given `suffixes` and enclosing the result in angle
// brackets (const and non-const version).
namespace string_constants::detail {
constexpr inline std::string_view openAngle = "<";
constexpr inline std::string_view closeAngle = ">";
}  // namespace string_constants::detail
template <const std::string_view&... suffixes>
constexpr std::string_view makeQleverInternalIriConst() {
  using namespace string_constants::detail;
  return ad_utility::constexprStrCat<openAngle, QLEVER_INTERNAL_PREFIX_URL,
                                     suffixes..., closeAngle>();
}
template <typename... T>
inline std::string makeQleverInternalIri(const T&... suffixes) {
  return absl::StrCat("<", QLEVER_INTERNAL_PREFIX_URL, suffixes..., ">");
}

namespace string_constants::detail {
constexpr inline std::string_view empty = "";
}  // namespace string_constants::detail
constexpr inline std::string_view QLEVER_INTERNAL_PREFIX_IRI =
    makeQleverInternalIriConst<string_constants::detail::empty>();
constexpr inline std::string_view
    QLEVER_INTERNAL_PREFIX_IRI_WITHOUT_CLOSING_BRACKET =
        ad_utility::constexprStrCat<string_constants::detail::openAngle,
                                    QLEVER_INTERNAL_PREFIX_URL>();
namespace string_constants::detail {
constexpr inline std::string_view contains_entity = "contains-entity";
}  // namespace string_constants::detail
constexpr inline std::string_view CONTAINS_ENTITY_PREDICATE =
    makeQleverInternalIriConst<string_constants::detail::contains_entity>();
namespace string_constants::detail {
constexpr inline std::string_view contains_word = "contains-word";
}  // namespace string_constants::detail
constexpr inline std::string_view CONTAINS_WORD_PREDICATE =
    makeQleverInternalIriConst<string_constants::detail::contains_word>();

// Whether `predicate` is one of the full-text pseudo-predicates, which are
// rewritten into dedicated text operations rather than plain index scans.
constexpr bool isFullTextPseudoPredicate(std::string_view predicate) {
  return predicate == CONTAINS_ENTITY_PREDICATE ||
         predicate == CONTAINS_WORD_PREDICATE;
}

namespace string_constants::detail {
constexpr inline std::string_view text = "text";
}  // namespace string_constants::detail
constexpr inline std::string_view QLEVER_INTERNAL_TEXT_MATCH_PREDICATE =
    makeQleverInternalIriConst<string_constants::detail::text>();
namespace string_constants::detail {
constexpr inline std::string_view has_predicate = "has-predicate";
}  // namespace string_constants::detail
constexpr inline std::string_view HAS_PREDICATE_PREDICATE =
    makeQleverInternalIriConst<string_constants::detail::has_predicate>();
namespace string_constants::detail {
constexpr inline std::string_view has_pattern = "has-pattern";
}  // namespace string_constants::detail
constexpr inline std::string_view HAS_PATTERN_PREDICATE =
    makeQleverInternalIriConst<string_constants::detail::has_pattern>();
namespace string_constants::detail {
constexpr inline std::string_view default_graph = "default-graph";
}  // namespace string_constants::detail
constexpr inline std::string_view DEFAULT_GRAPH_IRI =
    makeQleverInternalIriConst<string_constants::detail::default_graph>();
namespace string_constants::detail {
constexpr inline std::string_view internal_graph = "internal-graph";
}  // namespace string_constants::detail
constexpr inline std::string_view QLEVER_INTERNAL_GRAPH_IRI =
    makeQleverInternalIriConst<string_constants::detail::internal_graph>();
namespace string_constants::detail {
constexpr inline std::string_view blank_node_prefix = "blank-node/";
}  // namespace string_constants::detail
constexpr inline std::string_view QLEVER_INTERNAL_BLANK_NODE_IRI_PREFIX =
    ad_utility::constexprStrCat<string_constants::detail::openAngle,
                                QLEVER_INTERNAL_PREFIX_URL,
                                string_constants::detail::blank_node_prefix>();

// The prefix of the new graph IRIs that are generated when a Graph Store
// Protocol PUT is made without specifying a graph.
namespace string_constants::detail {
constexpr inline std::string_view new_graph_prefix = "graph/";
}  // namespace string_constants::detail
constexpr inline std::string_view QLEVER_NEW_GRAPH_PREFIX =
    ad_utility::constexprStrCat<QLEVER_INTERNAL_PREFIX_URL,
                                string_constants::detail::new_graph_prefix>();

// The prefix of the SERVICE IRI used for a cached result with a name. Use as
// in `SERVICE <ql:cached-result-with-name-$query-name$> {}`.
namespace string_constants::detail {
constexpr inline std::string_view cachedResultWithNamePrefix =
    "cached-result-with-name-";
}  // namespace string_constants::detail
constexpr inline std::string_view CACHED_RESULT_WITH_NAME_PREFIX =
    ad_utility::constexprStrCat<
        QLEVER_INTERNAL_PREFIX_URL,
        string_constants::detail::cachedResultWithNamePrefix>();

constexpr inline std::pair<std::string_view, std::string_view> GEOF_PREFIX = {
    "geof", "http://www.opengis.net/def/function/geosparql/"};
constexpr inline std::pair<std::string_view, std::string_view> MATH_PREFIX = {
    "math", "http://www.w3.org/2005/xpath-functions/math#"};
constexpr inline std::pair<std::string_view, std::string_view> XSD_PREFIX = {
    "xsd", "http://www.w3.org/2001/XMLSchema#"};
constexpr inline std::pair<std::string_view, std::string_view> QL_PREFIX = {
    QLEVER_INTERNAL_PREFIX_NAME, QLEVER_INTERNAL_PREFIX_URL};

constexpr inline std::string_view QLEVER_INTERNAL_VARIABLE_PREFIX =
    "?_QLever_internal_variable_";

constexpr inline std::string_view QLEVER_INTERNAL_BLANKNODE_VARIABLE_PREFIX =
    "?_QLever_internal_variable_bn_";

constexpr inline std::string_view
    QLEVER_INTERNAL_VARIABLE_QUERY_PLANNER_PREFIX =
        "?_QLever_internal_variable_qp_";

constexpr inline std::string_view SCORE_VARIABLE_PREFIX = "?ql_score_";
constexpr inline std::string_view MATCHINGWORD_VARIABLE_PREFIX =
    "?ql_matchingword_";

namespace constants::details::strings {
constexpr inline std::string_view langtag{"langtag"};
constexpr inline std::string_view hasWord{"has-word"};
}  // namespace constants::details::strings
constexpr inline std::string_view LANGUAGE_PREDICATE =
    makeQleverInternalIriConst<constants::details::strings::langtag>();
// The prefix of QLever's internal representation of a language-tagged
// predicate, which is the language tag enclosed in `@`, e.g. `@en@<...>`.
constexpr inline std::string_view LANGUAGE_TAGGED_PREDICATE_PREFIX = "@";
constexpr inline std::string_view HAS_WORD_PREDICATE =
    makeQleverInternalIriConst<constants::details::strings::hasWord>();

// Internal predicates that link an RDF 1.2 triple term to its components.
// See the storage description in `index/IndexBuilderTypes.h`.
namespace constants::details::strings {
constexpr inline std::string_view ttSubject{"tt-subject"};
constexpr inline std::string_view ttPredicate{"tt-predicate"};
constexpr inline std::string_view ttObject{"tt-object"};
}  // namespace constants::details::strings
constexpr inline std::string_view TRIPLE_TERM_SUBJECT_PREDICATE =
    makeQleverInternalIriConst<constants::details::strings::ttSubject>();
constexpr inline std::string_view TRIPLE_TERM_PREDICATE_PREDICATE =
    makeQleverInternalIriConst<constants::details::strings::ttPredicate>();
constexpr inline std::string_view TRIPLE_TERM_OBJECT_PREDICATE =
    makeQleverInternalIriConst<constants::details::strings::ttObject>();

// TODO<joka921> Move them to their own file, make them strings, remove
// duplications, etc.
constexpr inline char XSD_STRING[] = "http://www.w3.org/2001/XMLSchema#string";
constexpr inline char XSD_DATETIME_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#dateTime";
constexpr inline char XSD_DATE_TYPE[] = "http://www.w3.org/2001/XMLSchema#date";
constexpr inline char XSD_GYEAR_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#gYear";
constexpr inline char XSD_GYEARMONTH_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#gYearMonth";
constexpr inline char XSD_DAYTIME_DURATION_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#dayTimeDuration";

constexpr inline char XSD_INT_TYPE[] = "http://www.w3.org/2001/XMLSchema#int";
constexpr inline char XSD_INTEGER_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#integer";
constexpr inline char XSD_FLOAT_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#float";
constexpr inline char XSD_DOUBLE_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#double";
constexpr inline char XSD_DECIMAL_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#decimal";

constexpr inline char XSD_NON_POSITIVE_INTEGER_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#nonPositiveInteger";
constexpr inline char XSD_NEGATIVE_INTEGER_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#negativeInteger";
constexpr inline char XSD_LONG_TYPE[] = "http://www.w3.org/2001/XMLSchema#long";
constexpr inline char XSD_SHORT_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#short";
constexpr inline char XSD_BYTE_TYPE[] = "http://www.w3.org/2001/XMLSchema#byte";
constexpr inline char XSD_NON_NEGATIVE_INTEGER_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#nonNegativeInteger";
constexpr inline char XSD_UNSIGNED_LONG_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#unsignedLong";
constexpr inline char XSD_UNSIGNED_INT_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#unsignedInt";
constexpr inline char XSD_UNSIGNED_SHORT_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#unsignedShort";
constexpr inline char XSD_POSITIVE_INTEGER_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#positiveInteger";
constexpr inline char XSD_BOOLEAN_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#boolean";
constexpr inline char XSD_ANYURI_TYPE[] =
    "http://www.w3.org/2001/XMLSchema#anyURI";
constexpr inline char RDF_PREFIX[] =
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
constexpr inline char RDF_LANGTAG_STRING[] =
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString";

constexpr inline std::string_view GEO_WKT_LITERAL =
    "http://www.opengis.net/ont/geosparql#wktLiteral";
constexpr inline std::string_view GEO_JSON_LITERAL =
    "http://www.opengis.net/ont/geosparql#geoJSONLiteral";
namespace string_constants::detail {
constexpr inline std::string_view geo_literal_prefix = "\"^^<";
}  // namespace string_constants::detail
static constexpr std::string_view GEO_LITERAL_SUFFIX =
    ad_utility::constexprStrCat<string_constants::detail::geo_literal_prefix,
                                GEO_WKT_LITERAL,
                                string_constants::detail::closeAngle>();

constexpr std::string_view SF_PREFIX = "http://www.opengis.net/ont/sf#";

// The key under which the datetime when the index build started is stored in
// the index configuration.
constexpr inline std::string_view DATE_OF_INDEX_BUILD_KEY =
    "date-of-index-build";

// The datetime format used for the `date-of-index-build` entry in the index
// configuration (the time when the build started), e.g.
// `2026-07-12T14:03:52Z` (UTC).
constexpr inline std::string_view DATE_OF_INDEX_BUILD_FORMAT =
    "%Y-%m-%dT%H:%M:%SZ";

constexpr inline std::string_view ERROR_IGNORE_CASE_UNSUPPORTED =
    "Key \"ignore-case\" is no longer supported. Please remove this key from "
    "your settings.json and rebuild your index. You can optionally specify the "
    "\"locale\" key, otherwise \"en.US\" will be used as default";
constexpr inline std::string_view WARNING_ASCII_ONLY_PREFIXES =
    "You specified \"ascii-prefixes-only = true\", which enables faster "
    "parsing for well-behaved TTL files";
// " but only works correctly if there are no escape sequences in "
// "prefixed names (e.g., rdfs:label\\,el is not allowed), no multiline "
// "literals, and the regex \". *\\n\" only matches at the end of a triple. "
// "Most Turtle files fulfill these properties (e.g. that from Wikidata), "
// "but not all";

constexpr inline std::string_view WARNING_PARALLEL_PARSING =
    "You specified \"parallel-parsing = true\", which enables faster parsing "
    "for TTL files with a well-behaved use of newlines";
constexpr inline std::string_view LOCALE_DEFAULT_LANG = "en";
constexpr inline std::string_view LOCALE_DEFAULT_COUNTRY = "US";
constexpr inline bool LOCALE_DEFAULT_IGNORE_PUNCTUATION = false;

// Constants for the range of valid compression prefixes
// all ASCII- printable characters are left out.
// when adding more special characters to the vocabulary make sure to leave out
// \n since the vocabulary is stored in a text file line by line.
// All prefix codes have a most significant bit of 1. This means the prefix
// codes are never valid UTF-8 and thus it is always able to determine, whether
// this vocabulary was compressed or not.
constexpr inline uint8_t MIN_COMPRESSION_PREFIX = 129;
constexpr inline uint8_t NUM_COMPRESSION_PREFIXES = 126;
// if this is the first character of a compressed string, this means that no
// compression has been applied to  a word
constexpr inline uint8_t NO_PREFIX_CHAR =
    MIN_COMPRESSION_PREFIX + NUM_COMPRESSION_PREFIXES;

// When asked to make room for X ids in the cache, actually make room for X
// times this factor.
constexpr inline size_t MAKE_ROOM_SLACK_FACTOR = 2;

// The maximal number of columns an `IdTable` (an intermediate result of
// query evaluation) may have to be able to use the more efficient `static`
// implementation (For details see `IdTable.h`, `CallFixedSize.h` and the
// usage of `CALL_FIXED_SIZE` in the various subclasses of `Operation`.
// Increasing this number improves the runtime for operations on tables with
// more columns, but also increases compile times because more templates
// have to be instantiated. It might also be necessary to increase some internal
// compiler limits for the evaluation of constexpr functions and templates.
// Under QLEVER_CHEAPER_COMPILATION the value is lowered to reduce the number
// of template instantiations and thereby speed up debug builds.
#ifdef QLEVER_CHEAPER_COMPILATION
constexpr inline int DEFAULT_MAX_NUM_COLUMNS_STATIC_ID_TABLE = 1;
#else
constexpr inline int DEFAULT_MAX_NUM_COLUMNS_STATIC_ID_TABLE = 5;
#endif

// Interval in which an enabled watchdog would check if
// `CancellationHandle::throwIfCancelled` is called regularly.
constexpr inline std::chrono::milliseconds DESIRED_CANCELLATION_CHECK_INTERVAL{
    50};

// In all permutations, the graph ID of the triple is stored as the fourth
// entry. During the index building it is important that this is the first
// column after the "actual" triple.
constexpr inline size_t ADDITIONAL_COLUMN_GRAPH_ID = 3;

// In the PSO and PSO permutations the patterns of the subject and object are
// stored at the following indices. Note that the col0 (the P) is not part of
// the result, so the column order for PSO is S O PatternS PatternO.
constexpr inline size_t ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN = 4;
constexpr inline size_t ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN = 5;

/// ANSI escape sequence for bold text in the console
constexpr inline std::string_view EMPH_ON = "\033[1m";
/// ANSI escape sequence to print "normal" text again in the console.
constexpr inline std::string_view EMPH_OFF = "\033[22m";

// Allowed range for geographical coordinates from WTK Text
constexpr inline double COORDINATE_LAT_MAX = 90.0;
constexpr inline double COORDINATE_LNG_MAX = 180.0;

// When operation results are returned as `application/qlever-results+json` the
// Operation string is echoed. This operation string is truncated to ensure
// performance.
constexpr inline size_t MAX_LENGTH_OPERATION_ECHO = 5000;

constexpr inline std::string_view GSP_DIRECT_GRAPH_IDENTIFICATION_PREFIX =
    "http-graph-store";

// The number of `BatchIoManager`s pooled by `VocabularyOnDisk` for batched
// vocabulary lookups (`lookupBatch`). Each manager owns an io_uring ring; the
// pool size bounds how many batch lookups can be served concurrently.
constexpr inline size_t NUM_VOCAB_BATCH_IO_MANAGERS = 8;

#endif  // QLEVER_SRC_GLOBAL_CONSTANTS_H
