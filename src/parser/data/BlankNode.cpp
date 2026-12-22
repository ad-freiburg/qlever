//  Copyright 2022, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>

#include "parser/data/BlankNode.h"

#include <absl/strings/str_cat.h>

#include <ctre-unicode.hpp>

#include "backports/StartsWithAndEndsWith.h"

namespace {
// CTRE regex pattern for C++17 compatibility
constexpr ctll::fixed_string blankNodeLabelRegex = "\\w(?:(?:\\w|-|\\.)*\\w)?";

// Roughly check the allowed characters of a blank node label. This is weaker
// than the SPARQL grammar, but good enough so that it will likely never be an
// issue.
void checkLabel(std::string_view label) {
  AD_CONTRACT_CHECK(ctre::match<blankNodeLabelRegex>(label));
}
}  // namespace

// _____________________________________________________________________________
BlankNode::BlankNode(bool generated, std::string_view label)
    : representation_{absl::StrCat(generated ? "_:g_" : "_:u_", label)} {
  checkLabel(label);
}

// _____________________________________________________________________________
BlankNode BlankNode::fromSparql(std::string representation) {
  AD_CONTRACT_CHECK(ql::starts_with(representation, "_:g_") ||
                    ql::starts_with(representation, "_:u_"));
  checkLabel(std::string_view{representation}.substr(prefixLength));
  return BlankNode{NoCheck{}, std::move(representation)};
}
