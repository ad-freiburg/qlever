// Copyright 2021, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Kalmbach<joka921> (johannes.kalmbach@gmail.com)

#ifndef QLEVER_RDFESCAPING_H
#define QLEVER_RDFESCAPING_H

#include <stdexcept>
#include <string>
#include <string_view>

namespace RdfEscaping {
// Thrown if a numeric escape sequence encodes a UTF-16 surrogate (U+D800 to
// U+DFFF) or a value above U+10FFFF, which RDF 1.2 forbids.
class InvalidNumericEscapeException : public std::runtime_error {
  using std::runtime_error::runtime_error;
};

namespace detail {
// Turn a sequence of at most 8 hexadecimal characters that encode a single
// Unicode codepoint (e.g. "00e4") into the corresponding UTF-8 string (e.g.
// "ä"). The input must be short enough to represent a single codepoint (at most
// 8 hex digits, the length of a `\UXXXXXXXX` escape); longer inputs violate a
// contract check. Throw an `InvalidNumericEscapeException` if the codepoint is
// a surrogate or above U+10FFFF. Exposed for unit testing.
std::string hexadecimalCharactersToUtf8Codepoint(std::string_view hex);
}  // namespace detail

/// Replaces each newline '\n' by an escaped newline '\\n', and each backslash
/// '\\' by an escaped backslash "\\\\". This is the minimal amount of escaping
/// that has to be done in order to store strings in a line-based text file.
std::string escapeNewlinesAndBackslashes(std::string_view literal);

/// Replaces each escaped newline "\\n" by a newline '\n', and each escaped
/// backslash "\\\\" by a single backslash '\\'. This is the inverted function
/// of escapeNewlinesAndBackslashes.
std::string unescapeNewlinesAndBackslashes(std::string_view literal);

/**
 * @brief convert a RDF Literal to a unified form that is used inside QLever.
 * Inputs that are no literals (are not surrounded by ', ", ''' or """) will
 * trigger an exception
 *
 * RDFLiterals in Turtle or Sparql can have several forms: They may either
 * be surrounded with one (" or ') quotation mark and contain all special
 * characters in escaped form, like "\\\t". Alternatively literals may be
 * surrounded by three (""" or ''') quotation marks. Then escapes are still
 * allowed, but several special characters (e.g. '\n' or '\t' may be contained
 * directly in the string (For details, see the Turtle or Sparql standard).
 *
 * This function converts any of these forms to a literal that starts and ends
 * with a single quotation mark ("content") and contains the originally escaped
 * characters directly, e.g. "al\"pha" becomes "al"pha".
 *
 * This is NOT a valid RDF form of literals, but this format is only used
 * inside QLever.
 */
std::string normalizeRDFLiteral(std::string_view origLiteral);

/**
 * Convert a literal in the form produced by `normalizeRDFLiteral` into a form
 * that is a valid literal in Turtle. For example, "al"pah" becomes "al\"pha"
 * and "be"ta"@en becomes "be\"ta"@en.
 *
 * If the `normLiteral` is not a literal, an AD_CONTRACT_CHECK will fail.
 */
std::string validRDFLiteralFromNormalized(std::string_view normLiteral);

// If `input` is an IRI in `<angleBrackets>` remove those. If it is a
// "literal"^^<withDatatype> (or with a language tag or nothing),
// only return the part between the quotation marks (`literal`) in the
// example. All other strings are returned unchanged.
std::string normalizedContentFromLiteralOrIri(std::string&& input);

/**
 * In an Iriref, the only allowed escapes are \uXXXX and '\UXXXXXXXX' ,where X
 * is hexadecimal ([0-9a-fA-F]). This function replaces these escapes by the
 * corresponding UTF-8 character.
 * @param iriref An Iriref of the form <Content...>
 * @return The same Iriref but with the escape sequences replaced by their
 * actual value
 */
std::string unescapeIriref(std::string_view iriref);

// Same as `unescapeIriref` above, but do not allocate if there is nothing to
// unescape: return a view of the unescaped Iriref (including the angle
// brackets). If `iriref` contains no escape sequence (by far the most common
// case when parsing RDF input), a view of `iriref` itself is returned and
// `buffer` is left untouched, which tells the caller that it can keep using
// the original string. Otherwise the unescaped Iriref is stored in `buffer`
// and a view of `buffer` is returned. `buffer` must be empty when calling this
// function and has to outlive the returned view.
std::string_view unescapeIriref(std::string_view iriref, std::string& buffer);

/**
 * This function unescapes a prefixedIri (the "local" part in the form
 * prefix:local). These may only contain so-called "reserved character escape
 * sequences": reserved character escape sequences consist of a '\' followed
 * by one of ~.-!$&'()*+,;=/?#@%_ and represent the character to the right of
 * the '\'.
 */
std::string unescapePrefixedIri(std::string_view literal);

/**
 * Escape a string according to RFC4180 for a csv field by adding quotes
 * around the input and escaping any existing quotes if necessary.
 *
 * See https://www.ietf.org/rfc/rfc4180.txt for more information.
 */
std::string escapeForCsv(std::string input);

// Escape a term for the TSV format of SPARQL results, see
// https://www.w3.org/TR/sparql11-results-csv-tsv/#tsv-terms . In a literal
// (a string of the form `"content"`, optionally followed by a language tag or
// datatype), escape quotes, backslashes, newlines, carriage returns, and tabs
// in the content. For example, `"a"b"@en` becomes `"a\"b"@en`. In all other
// terms, only escape newlines, carriage returns, and tabs.
//
// NOTE: Only pass RDF terms in QLever's internal representation or strings
// that do not start with a quote. Any string that starts with a quote and
// contains a second one is treated as a literal.
std::string escapeForTsv(std::string input);

// Escape a string to be compatible with XML.
std::string escapeForXml(std::string input);

// Append the content of a literal that does not contain the surrounding
// quotation marks to `res`. Escaped characters are appended in their unescaped
// format, e.g. "Hello \' World" -> "Hello' World".
void unescapeLiteral(std::string_view input, std::string& res);

// Like `unescapeLiteral`, but the `input` contains the surrounding quotation
// marks (either one or three `"` or `'`), which are not appended to `res`.
void unescapeLiteralWithQuotesRemoved(std::string_view input, std::string& res);

}  // namespace RdfEscaping

#endif  // QLEVER_RDFESCAPING_H
