// Copyright 2014 - 2025 University of Freiburg
// Chair of Algorithms and Data Structures.
// Authors: Björn Buchhold <buchhold@cs.uni-freiburg.de> [2014 - 2017]
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include <absl/functional/bind_front.h>

#include <boost/program_options.hpp>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <string>

#include "CompilationInfo.h"
#include "global/Constants.h"
#include "global/RuntimeParameters.h"
#include "index/ConstantsIndexBuilding.h"
#include "libqlever/Qlever.h"
#include "util/KernelBugWorkaround.h"
#include "util/ProgramOptionsHelpers.h"
#include "util/ReadableNumberFacet.h"
#include "util/ResourceMonitor.h"
#include "util/json.h"

using std::string;

// The configuration of jemalloc for this binary: reuse freed allocations of
// any size instead of returning the large ones to the OS at once, and use only
// two arenas. Both settings can be overridden by the `MALLOC_CONF` environment
// variable. The symbol is ignored if jemalloc was not found at build time (see
// `CMakeLists.txt`).
//
// NOTE 1: The index builder allocates, frees, and reallocates very large
// buffers (sorter blocks, merge output blocks) all the time. By default,
// jemalloc returns an allocation above its `oversize_threshold` (8 MB) to the
// OS as soon as it is freed. The next such allocation is then faulted in page
// by page again, which costs a large share of the CPU time of the index build.
//
// NOTE 2: A freed buffer is only reused by allocations from the same arena. A
// small number of arenas makes the reuse work across threads and keeps the
// resident memory lower.
//
// NOTE 3: Transparent huge pages (`thp:always`) were measured to make the
// index build slower, because every freshly faulted huge page is zeroed
// completely.
//
// NOTE 4: Keep the pointer itself non-`const`. A `const` pointer has internal
// linkage, so jemalloc would silently not see the symbol.
extern "C" {
const char* malloc_conf = "oversize_threshold:0,narenas:2";
}

namespace po = boost::program_options;

// Check that `values` has exactly one or `numFiles` many entries. An empty
// vector will also be accepted. If this condition is violated, throw an
// exception. This is used to validate the parameters for file types and default
// graphs.
static constexpr auto checkNumParameterValues =
    [](size_t numFiles, const auto& values, std::string_view parameterName) {
      if (values.empty()) {
        return;
      }
      if (values.size() == 1 || values.size() == numFiles) {
        return;
      }
      auto error = absl::StrCat(
          "The parameter \"", parameterName,
          "\" must be specified either exactly once (in which case it is "
          "used for all input files) or exactly as many times as there are "
          "input files, in which case each input file has its own value.",
          " The parameter can also be omitted entirely, in which "
          " case a default value is used for all input files.");
      throw std::runtime_error{error};
    };

// Convert the `filetype` string, which must be "ttl", "nt", or "nq" to the
// corresponding `qlever::Filetype` value. If no filetyp is given, try to deduce
// the type from the filename.
qlever::Filetype getFiletype(std::optional<std::string_view> filetype,
                             std::string_view filename) {
  auto impl = [](std::string_view s) -> std::optional<qlever::Filetype> {
    if (s == "ttl" || s == "nt") {
      return qlever::Filetype::Turtle;
    } else if (s == "nq") {
      return qlever::Filetype::NQuad;
    } else {
      return std::nullopt;
    }
  };
  if (filetype.has_value()) {
    auto result = impl(filetype.value());
    if (result.has_value()) {
      return result.value();
    } else {
      throw std::runtime_error{
          absl::StrCat("The value of --file-format or -F must be one of "
                       "`ttl`, `nt`, or `nq`, but is `",
                       filetype.value(), "`")};
    }
  }

  auto posOfDot = filename.rfind('.');
  auto throwNotDeducable = [&filename]() {
    throw std::runtime_error{absl::StrCat(
        "Could not deduce the file format from the filename \"", filename,
        "\". Either use files with names that end on `.ttl`, `.nt`, or `.nq`, "
        "or explicitly set the format of the file via --file-format or -F")};
  };
  if (posOfDot == std::string::npos) {
    throwNotDeducable();
  }
  auto deducedType = impl(filename.substr(posOfDot + 1));
  if (deducedType.has_value()) {
    return deducedType.value();
  } else {
    throwNotDeducable();
  }
  // The following line is necessary because Clang and GCC currently can't
  // deduce that the above `else` case always throws and there is currently no
  // way to mark the `throwNotDeducable` lambda as `[[noreturn]]`.
  AD_FAIL();
}

// Get the parameter value at the given index. If the vector is empty, return
// the given `defaultValue`. If the vector has exactly one element, return that
// element, no matter what the index is.
template <typename T, typename TsList>
T getParameterValue(size_t idx, const TsList& values, const T& defaultValue) {
  if (values.empty()) {
    return defaultValue;
  }
  if (values.size() == 1) {
    return values.at(0);
  }
  return values.at(idx);
}
// Convert the parameters for the filenames, file types, default graphs,
// parallel parsing, and base IRIs into a `vector<InputFileSpecification>`.
auto getFileSpecifications = [](const auto& filetype, auto& inputFile,
                                const auto& defaultGraphs,
                                const auto& parseParallel,
                                const auto& baseIris) {
  auto check = absl::bind_front(checkNumParameterValues, inputFile.size());
  check(filetype, "--file-format, -F");
  check(defaultGraphs, "--default-graph, -g");
  check(parseParallel, "--parallel-parsing, p");
  check(baseIris, "--base-iri");

  std::vector<qlever::InputFileSpecification> fileSpecs;
  for (size_t i = 0; i < inputFile.size(); ++i) {
    auto type = getParameterValue<std::optional<std::string_view>>(
        i, filetype, std::nullopt);

    auto defaultGraph = getParameterValue<std::optional<string>>(
        i, defaultGraphs, std::nullopt);
    if (defaultGraph == "-") {
      defaultGraph = std::nullopt;
    }

    bool parseInParallel = getParameterValue(i, parseParallel, false);
    bool parseInParallelSetExplicitly = i < parseParallel.size();
    auto& filename = inputFile.at(i);

    // Determine the initial base IRI, with the special values `-` (no base IRI)
    // and `file-location` (the `file:` IRI of the input file).
    auto baseIriString =
        getParameterValue<std::optional<string>>(i, baseIris, std::nullopt);
    std::optional<qlever::util::ParsedIri> baseIri;
    if (baseIriString == "file-location") {
      if (filename == "-") {
        throw std::runtime_error{
            "The base IRI `file-location` cannot be used for the input that "
            "is read from stdin"};
      }
      baseIri = qlever::util::ParsedIri{qlever::fileIriFromPath(filename)};
      AD_LOG_INFO << "Using " << baseIri->toIriString()
                  << " as the base IRI of the input file \"" << filename << "\""
                  << std::endl;
    } else if (baseIriString.has_value() && baseIriString != "-") {
      baseIri = qlever::util::ParsedIri{baseIriString.value()};
    }

    if (filename == "-") {
      filename = "/dev/stdin";
    }
    auto& spec = fileSpecs.emplace_back(
        filename, getFiletype(type, filename), std::move(defaultGraph),
        parseInParallel, parseInParallelSetExplicitly);
    spec.baseIri_ = std::move(baseIri);
  }
  return fileSpecs;
};

// Helper to convert the JSON given for writing materialized views to a proper
// `WriteMaterializedViews` vector.
qlever::IndexBuilderConfig::WriteMaterializedViews parseMaterializedViewsJson(
    std::string_view materializedViewsJson) {
  qlever::IndexBuilderConfig::WriteMaterializedViews views;
  if (!materializedViewsJson.empty()) {
    AD_LOG_DEBUG << "Parsing materialized views configuration ..." << std::endl;
    try {
      auto viewsJson = nlohmann::json::parse(materializedViewsJson);
      if (!viewsJson.is_object()) {
        throw std::runtime_error(
            "The --materialized-views option must be a JSON object "
            "mapping view names to SPARQL queries.");
      }
      for (auto& [viewName, query] : viewsJson.items()) {
        if (!query.is_string()) {
          throw std::runtime_error(absl::StrCat(
              "Query for materialized view '", viewName,
              "' must be a string, but got type: ", jsonToTypeString(query)));
        }
        views.push_back({std::move(viewName), query.get<std::string>()});
      }
    } catch (const nlohmann::json::exception& e) {
      throw std::runtime_error(
          absl::StrCat("Failed to parse materialized views JSON: ", e.what()));
    }
  }
  return views;
}

// Main function.
int main(int argc, char** argv) {
  // Copy the git hash and datetime of compilation (which require relinking)
  // to make them accessible to other parts of the code
  qlever::version::copyVersionInfo();
  setlocale(LC_CTYPE, "");

  std::locale loc;
  ad_utility::ReadableNumberFacet facet(1);
  std::locale locWithNumberGrouping(loc, &facet);
  ad_utility::Log::imbue(locWithNumberGrouping);
  // Avoid a bug of some Linux kernels on arm64, see `KernelBugWorkaround.h`.
  ad_utility::kernelBugWorkaround::applyIfNeeded();

  qlever::IndexBuilderConfig config;
  std::vector<string> filetype;
  std::vector<string> inputFile;
  std::vector<string> defaultGraphs;
  std::vector<string> baseIris;
  std::vector<bool> parseParallel;
  std::string materializedViewsJson;
  // The file with the content of `config.settingsJson_`.
  std::string settingsFile;
  // NOTE: Not parsed into `config.indexRowsPerBlock_` directly, because
  // `boost::program_options` cannot parse a `std::optional<size_t>` (see the
  // `validate` functions in `util/ProgramOptionsHelpers.h`). `NonNegative` also
  // rejects a negative value right away.
  std::optional<ad_utility::NonNegative> indexRowsPerBlock;
  bool noResourceUsageLog = false;
  std::string vocabularyOrder;
  uint32_t resourceUsageIntervalS = 1;

  ad_utility::ParameterToProgramOptionFactory optionFactory{
      &globalRuntimeParameters};

  boost::program_options::options_description boostOptions(
      "Options for qlever-index");
  auto add = [&boostOptions](auto&&... args) {
    boostOptions.add_options()(AD_FWD(args)...);
  };
  add("help,h", "Produce this help message.");
  add("version,v", "Print version information.");
  add("index-basename,i", po::value(&config.baseName_)->required(),
      "The basename of the output files (required).");
  add("kg-input-file,f", po::value(&inputFile),
      "The file with the knowledge graph data to be parsed from. If omitted, "
      "will read from stdin.");
  add("file-format,F", po::value(&filetype),
      "The format of the input file with the knowledge graph data. Must be one "
      "of [nt|ttl|nq]. Can be specified once (then all files use that format), "
      "or once per file, or not at all (in that case, the format is deduced "
      "from the filename suffix if possible).");
  add("default-graph,g", po::value(&defaultGraphs),
      "The graph IRI without angle brackets. Write `-` for the default graph. "
      "Can be omitted (then all files use the default graph), specified once "
      "(then all files use that graph), or once per file.");
  add("base-iri", po::value(&baseIris),
      "The initial base IRI without angle brackets, against which the "
      "relative IRIs of the input file are resolved until the file declares "
      "its own base IRI. It must be an absolute IRI (with a scheme like "
      "`http:`). Write `-` for no base IRI (then relative IRIs are "
      "kept as they are), and `file-location` for the `file:` IRI of the "
      "input file. Can be omitted (then no file has a base IRI), specified "
      "once (then all files use that base IRI), or once per file.");
  add("parallel-parsing,p", po::value(&parseParallel),
      "Enable or disable the parallel parser for all files (if specified once) "
      "or once per input file. Parallel parsing works for all input files "
      "using the N-Triples or N-Quads format, as well as for well-behaved "
      "Turtle files, where all the prefix declarations come in one block at "
      "the beginning and there are no multiline literals");
  add("kg-index-name,K", po::value(&config.kbIndexName_),
      "The name of the knowledge graph index (default: basename of "
      "`kg-input-file`).");

  // Options for the text index.
  add("text-docs-input-file,d", po::value(&config.docsfile_),
      "The full text of the text records from which to build the text index.");
  add("text-words-input-file,w", po::value(&config.wordsfile_),
      "Words of the text records from which to build the text index.");
  add("text-words-from-literals,W",
      po::bool_switch(&config.addWordsFromLiterals_),
      "Consider all literals from the internal vocabulary as text records. Can "
      "be combined with `text-docs-input-file` and `text-words-input-file`");
  add("text-index-name,T", po::value(&config.textIndexName_),
      "The name of the text index (default: basename of "
      "text-words-input-file).");
  add("add-text-index,A", po::bool_switch(&config.onlyAddTextIndex_),
      "Only build the text index. Assumes that a knowledge graph index with "
      "the same `index-basename` already exists.");
  add("bm25-b", po::value(&config.bScoringParam_),
      "Sets the b param in the BM25 scoring metric for the fulltext index."
      " This has to be between (including) 0 and 1.");
  add("bm25-k", po::value(&config.kScoringParam_),
      "Sets the k param in the BM25 scoring metric for the fulltext index."
      "This has to be greater than or equal to 0.");
  add("set-scoring-metric,S", po::value(&config.textScoringMetric_),
      R"(Sets the scoring metric used. Options are "explicit" for explicit )"
      "scores that are read from the wordsfile, "
      R"("tf-idf" for tf idf )"
      R"(and "bm25" for bm25. The default is "explicit".)");

  // Options for the knowledge graph index.
  add("settings-file,s", po::value(&settingsFile),
      "A JSON file, where various settings can be specified (see the QLever "
      "documentation).");
  add("no-patterns", po::bool_switch(&config.noPatterns_),
      "Disable the precomputation for `ql:has-predicate`.");
  add("only-pso-and-pos-permutations,o",
      po::bool_switch(&config.onlyPsoAndPos_),
      "Only build the PSO and POS permutations. This is faster, but then "
      "queries with predicate variables are very slow");
  add("add-has-word-triples", po::bool_switch(&config.addHasWordTriples_),
      "Add `ql:has-word` triples for each word in each literal. This enables "
      "keyword search in literals via `?literal ql:has-word \"word\"`.");
  auto hasWordNormalizationDescription = absl::StrCat(
      "The normalization of the words of the `ql:has-word` triples. Literals "
      "are always split at non-alphanumeric characters and the words are "
      "lowercased; with `lowercase-no-accents`, all combining marks are also "
      "removed (e.g. \"Café\" becomes \"cafe\"). The latter is meant for "
      "text in the Latin, Greek or Cyrillic script; in other scripts it also "
      "removes marks that are not accents (e.g. the vowel signs of Thai). One "
      "of ",
      ad_utility::HasWordNormalization::getListOfSupportedValues(),
      ", the default is `lowercase`.");
  add("has-word-normalization", po::value(&config.hasWordNormalization_),
      hasWordNormalizationDescription.c_str());
  add("has-word-restrict-predicates",
      po::value(&config.hasWordRestrictPredicates_)->composing()->multitoken(),
      "Space-separated list of predicate IRIs in angle brackets. If "
      "specified, the `ql:has-word` triples are only added for literals that "
      "are the object of a triple with one of these predicates. Requires "
      "`--add-has-word-triples`.");
  auto msg = absl::StrCat(
      "The vocabulary implementation for strings in qlever, can be any of ",
      ad_utility::VocabularyType::getListOfValuesForIndexBuilding());
  add("vocabulary-type", po::value(&config.vocabType_), msg.c_str());

  add("vocabulary-order",
      po::value(&vocabularyOrder)->default_value("codepoint"),
      "The order of the IRIs and literals in the vocabulary: `codepoint` (the "
      "default), `collation-for-language-tags`, or `legacy`. The order "
      "affects ORDER BY, the comparisons `<` and `>` on strings, and prefix "
      "filters like `REGEX(?x, \"^abc\")`. With `codepoint`, these follow "
      "the SPARQL standard: `A` < `B` < `a` < `b`, and prefix filters match "
      "exactly. The order `codepoint` is also fast to compute and does not "
      "depend on the version of ICU. The order `collation-for-language-tags` "
      "is like `codepoint`, except that the literals with a language tag are "
      "sorted by the ICU collation of the locale from the settings file "
      "among themselves (prefix filters match exactly, and are as fast as "
      "with `codepoint` for all other literals and for IRIs). The order "
      "`legacy` is the order of all indexes built before this option "
      "existed: all IRIs and literals follow the ICU collation (`a` < `A` < "
      "`b` < `B`), and prefix filters ignore case and accents. The index "
      "records the order, and the server uses the same order. A QLever "
      "binary built without ICU (`QLEVER_NO_UNICODE`) always compares by "
      "codepoints.");

  add("geo-point-encoding", po::value(&config.geoPointEncoding_),
      "How geo points are encoded in the IDs of the index: `z-order` (the "
      "default), or `lat-major`, which is how they were encoded before "
      "2026-09-26. The encoding `lat-major` is deprecated, only use it if "
      "you need to be compatible with software that decodes the IDs of an "
      "index. With it, a spatial prefilter on points can only restrict the "
      "latitude.");

  add("build-geometry-store",
      po::value(&config.buildGeometryStore_)
          ->default_value(config.buildGeometryStore_,
                          config.buildGeometryStore_ ? "true" : "false")
          ->implicit_value(true, "true"),
      "Whether to parse the WKT literals into a persistent geometry store "
      "during the index build (`true` or `false`, `true` if no value is "
      "given), such that spatial joins "
      "with `libspatialjoin` do not have to parse them again. Only has an "
      "effect with a vocabulary type that splits off the geometries "
      "(`on-disk-compressed-geo-split`).");

  add("encode-as-id",
      po::value(&config.prefixesForIdEncodedIris_)->composing()->multitoken(),
      "Space-separated list of IRI prefixes (without angle brackets). "
      "IRIs that start with one of these prefixes, followed by a sequence of "
      "digits, do not require a vocabulary entry, but are directly encoded "
      "in the ID. NOTE: When using ORDER BY, the order among encoded IRIs and "
      "among non-encoded IRIs is correct, but the order between encoded "
      "and non-encoded IRIs is not");

  add("iri-as-blank-node-regexes",
      po::value(&config.blankNodeIriRegexes_)->composing()->multitoken(),
      "Space-separated list of regexes. An IRI that is fully matched by one of "
      "these regexes (via RE2 full match) is not stored in the vocabulary, but "
      "converted to a blank node. This saves memory for IRIs that only act as "
      "internal connector nodes (e.g. statement nodes). The regex is matched "
      "against the full IRI text including the angle brackets and has to cover "
      "the entire IRI, so each regex must start with `<`; to allow an "
      "arbitrary "
      "suffix, end it with `.*`, e.g. the regex "
      "`<https://example\\.org/statement/.*>` matches "
      "`<https://example.org/statement/42>`. Only IRIs are affected. NOTE: "
      "This is an experimental feature. The affected IRIs behave as ordinary "
      "blank nodes, so they are no longer recognized as those IRIs if used, "
      "e.g., in a query or an update.");

  // Options for the index building process.
  add("stxxl-memory,m", po::value(&config.memoryLimit_),
      "The amount of memory in to use for sorting during the index build. "
      "Decrease if the index builder runs out of memory.");
  add("parser-buffer-size,b", po::value(&config.parserBufferSize_),
      "The size of the buffer used for parsing the input files. This must be "
      "large enough to hold a single input triple. Default: 10 MB.");
  auto rowsPerBlockDescription = absl::StrCat(
      "The number of rows of one block of the permutations (and of the other "
      "sorted lists of the index, like materialized views). Index scans "
      "always read whole blocks, so a smaller value makes selective scans "
      "read fewer rows, at the price of more block metadata (which is held in "
      "RAM) and a slightly larger index. The value is stored in the index, so "
      "that the server uses the same block size when it writes sorted lists "
      "(for example, for a materialized view). Default: ",
      DEFAULT_INDEX_ROWS_PER_BLOCK, ".");
  add("index-rows-per-block", po::value(&indexRowsPerBlock),
      rowsPerBlockDescription.c_str());
  add("keep-temporary-files,k", po::bool_switch(&config.keepTemporaryFiles_),
      "Do not delete temporary files from index creation for debugging.");
  add("materialized-views", po::value(&materializedViewsJson),
      "create materialized views after index building. Takes a JSON object "
      "mapping view names to SELECT queries for writing the view, for example: "
      R"({"view1": "SELECT ...", "view2": "SELECT ..."})");
  add("no-resource-usage-log", po::bool_switch(&noResourceUsageLog),
      "Disable the resource-usage log. By default a TSV log of the RSS, CPU "
      "and disk I/O of the index build, plus the system-wide I/O stall (Linux "
      "only), is written next to the index files "
      "(`<index-basename>.index.resource-usage-log.tsv`).");
  add("resource-usage-interval-s",
      po::value(&resourceUsageIntervalS)->default_value(1),
      "The sampling interval of the resource-usage log in seconds.");
  auto logLevelDescription = absl::StrCat(
      "Runtime log level: FATAL, ERROR, WARN, INFO, DEBUG, TIMING, or TRACE. "
      "Default is INFO. The compile-time level (",
      LogLevel{ad_utility::compileTimeLogLevel}.toString(),
      ") applies as an upper bound — messages above it are never emitted "
      "regardless of this setting.");
  add("log-level",
      optionFactory.getProgramOption<&RuntimeParameters::logLevel_>(),
      logLevelDescription.c_str());
  add("num-threads,j", po::value(&config.numThreads_),
      "The number of threads used during the index build. Must be at least 1. "
      "Default: the number of hardware threads of the machine. NOTE: Currently "
      "the first pass (parsing the input and creating the partial "
      "vocabularies), the conversion to global IDs, and the shared thread pool "
      "that the permutation writer runs on use this number; the other phases "
      "use their own parallelism (making all phases respect this option is "
      "work in progress). The memory of the first pass grows "
      "linearly with this number, since each thread holds one batch of "
      "`num-triples-per-batch` triples with its partial vocabulary in RAM.");

  // Process command line arguments.
  po::variables_map optionsMap;

  try {
    po::store(po::parse_command_line(argc, argv, boostOptions), optionsMap);
    if (optionsMap.count("help")) {
      std::cout << boostOptions << std::endl;
      return EXIT_SUCCESS;
    }
    if (optionsMap.count("version")) {
      std::cout << argv[0] << " " << qlever::version::ProjectVersion
                << std::endl;
      return EXIT_SUCCESS;
    }
    po::notify(optionsMap);
    if (vocabularyOrder == "codepoint") {
      config.codepointOrder_ = true;
    } else if (vocabularyOrder == "collation-for-language-tags") {
      config.codepointOrder_ = false;
      config.collationForLanguageTags_ = true;
    } else if (vocabularyOrder == "legacy") {
      config.codepointOrder_ = false;
    } else {
      throw std::runtime_error{
          "The value of `--vocabulary-order` must be `codepoint`, "
          "`collation-for-language-tags`, or `legacy`"};
    }
  } catch (const std::exception& e) {
    std::cerr << "Error in command-line argument: " << e.what() << std::endl;
    std::cerr << boostOptions << std::endl;
    return EXIT_FAILURE;
  }

  AD_LOG_INFO << EMPH_ON << "QLever index builder "
              << qlever::version::ProjectVersion << ", compiled on "
              << qlever::version::DatetimeOfCompilation << " using git hash "
              << qlever::version::GitShortHash << EMPH_OFF << std::endl;

  try {
    // Samples RSS and CPU usage for the duration of the build.
    ad_utility::ResourceMonitor resourceMonitor;
    if (!noResourceUsageLog) {
      resourceMonitor.start(config.baseName_ + ".index.resource-usage-log.tsv",
                            ad_utility::ResourceMonitor::Mode::Truncate,
                            std::chrono::seconds{resourceUsageIntervalS});
    }
    // When no `--kg-input-file` is given, the KG data is read from stdin (as
    // documented in `--help`), except when only a text index is added to an
    // existing index (`--add-text-index`), which needs no KG input.
    if (inputFile.empty() && !config.onlyAddTextIndex_) {
      inputFile.emplace_back("-");
    }
    config.inputFiles_ = getFileSpecifications(
        filetype, inputFile, defaultGraphs, parseParallel, baseIris);
    config.writeMaterializedViews_ =
        parseMaterializedViewsJson(materializedViewsJson);
    // Read the settings file, whatever its name (`ad_utility::fileToJson`
    // rejects every filename that does not end with `.json`).
    if (!settingsFile.empty()) {
      try {
        config.settingsJson_ =
            nlohmann::json::parse(ad_utility::makeIfstream(settingsFile));
      } catch (const nlohmann::json::exception& e) {
        throw std::runtime_error{
            absl::StrCat("The settings file `", settingsFile,
                         "` could not be parsed as JSON: ", e.what())};
      }
    }
    if (indexRowsPerBlock.has_value()) {
      config.indexRowsPerBlock_ = indexRowsPerBlock.value();
    }
    config.validate();
    // For index building, let each permutation writer keep two blocks in flight
    // per thread of the global thread pool (whose size is only set to
    // `config.numThreads_` inside `Qlever::buildIndex`), such that the writer
    // can make progress while all the threads are compressing blocks. The
    // default is optimized for `rebuild-index`, where six permutations are
    // written simultaneously.
    //
    // NOTE: `config.validate()` guarantees that `config.numThreads_` is at
    // least 1.
    setRuntimeParameter<
        &RuntimeParameters::permutationWriterNumBlocksInFlight_>(
        2 * config.numThreads_);
    qlever::Qlever::buildIndex(config);
  } catch (std::exception& e) {
    AD_LOG_ERROR << "Creating the index for QLever failed with the following "
                    "exception: "
                 << e.what() << std::endl;
    return 2;
  }
  return 0;
}
