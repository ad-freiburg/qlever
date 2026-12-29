// Copyright 2011, University of Freiburg,
// Chair of Algorithms and Data Structures.
//   2011-2017 Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//   2018-     Johannes Kalmbach (kalmbach@informatik.uni-freiburg.de)
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include <pthread.h>

#include <boost/program_options.hpp>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

#include "CompilationInfo.h"
#include "engine/Server.h"
#include "global/Constants.h"
#include "global/RuntimeParameters.h"
#include "libqlever/Qlever.h"
#include "util/Algorithm.h"
#include "util/KernelBugWorkaround.h"
#include "util/ProgramOptionsHelpers.h"
#include "util/ReadableNumberFacet.h"
#include "util/ResourceMonitor.h"
#include "util/http/HttpProxyConfig.h"
#include "util/memorySize/MemorySize.h"
#include "util/metrics/Metrics.h"

using std::size_t;
using std::string;

namespace po = boost::program_options;

namespace {
// Set the stack size of all threads that are created from now on (including
// those of the HTTP server and of the thread pool for the queries) to
// `SERVER_THREAD_STACK_SIZE`. This is only implemented for glibc.
//
// NOTE: Parsing, planning, and executing a query are recursive, and the limits
// on the depth of this recursion assume a sufficiently large stack. Without
// this function, the stack size depends on the environment (with glibc, it is
// the stack size limit of the process when it was started, typically 8 MB, but
// only 2 MB when that limit is `unlimited`).
void setDefaultThreadStackSize() {
#ifdef __GLIBC__
  pthread_attr_t attributes;
  if (pthread_attr_init(&attributes) != 0) {
    return;
  }
  if (pthread_attr_setstacksize(&attributes,
                                SERVER_THREAD_STACK_SIZE.getBytes()) == 0) {
    pthread_setattr_default_np(&attributes);
  }
  pthread_attr_destroy(&attributes);
#endif
}
}  // namespace

// Main function.
int main(int argc, char** argv) {
  setDefaultThreadStackSize();
  // TODO<joka921> This is a hack, because the unit tests currently don't work
  // with the strip-columns feature.
  setRuntimeParameter<&RuntimeParameters::stripColumns_>(true);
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

  // Init variables that may or may not be
  // filled / set depending on the options.
  using ad_utility::NonNegative;

  qlever::EngineConfig config;
  std::string accessToken;
  bool noAccessCheck = false;
  unsigned short port;
  bool metricsEnabled = false;
  NonNegative numSimultaneousQueries = 1;
  bool noMetricsLog = false;
  bool noResourceUsageLog = false;
  uint32_t resourceUsageIntervalS = 2;
  std::string rebuildIndexStrategy;

  ad_utility::ParameterToProgramOptionFactory optionFactory{
      &globalRuntimeParameters};

  po::options_description options("Options for qlever-server");
  auto add = [&options](auto&&... args) {
    options.add_options()(AD_FWD(args)...);
  };
  add("help,h", "Produce this help message.");
  add("version,v", "Print version information.");
  // TODO<joka921> Can we output the "required" automatically?
  add("index-basename,i", po::value<std::string>(&config.baseName_)->required(),
      "The basename of the index files (required).");
  add("port,p", po::value<unsigned short>(&port)->required(),
      "The port on which HTTP requests are served (required).");
  add("access-token,a", po::value<std::string>(&accessToken)->default_value(""),
      "Access token for restricted API calls (default: no access).");
  add("no-access-check,n",
      po::bool_switch(&noAccessCheck)->default_value(false),
      "If set to true, no access-token check is performed for restricted API "
      "calls (default: false).");
  add("num-simultaneous-queries,j",
      po::value<NonNegative>(&numSimultaneousQueries)->default_value(1),
      "The number of queries that can be processed simultaneously.");
  add("memory-for-queries,m",
      optionFactory.getProgramOption<&RuntimeParameters::memoryForQueries_>(),
      "Limit on the total amount of memory that can be used for "
      "query processing and caching. If exceeded, query will return with "
      "an error, but the engine will not crash. Can be changed at runtime "
      "via the runtime parameter of the same name, where a decrease is "
      "only possible if the freed part is currently unused.");
  add("cache-max-size,c",
      optionFactory.getProgramOption<&RuntimeParameters::cacheMaxSize_>(),
      "Maximum memory size for all cache entries (pinned and "
      "not pinned). Note that the cache is part of the total memory "
      "limited by --memory-for-queries.");
  add("cache-max-size-single-entry,e",
      optionFactory
          .getProgramOption<&RuntimeParameters::cacheMaxSizeSingleEntry_>(),
      "Maximum size for a single cache entry. That is, "
      "results larger than this will not be cached unless pinned.");
  add("cache-max-size-lazy-result,E",
      optionFactory
          .getProgramOption<&RuntimeParameters::cacheMaxSizeLazyResult_>(),
      "Maximum size up to which lazy results will be cached by aggregating "
      "partial results. Caching does cause significant overhead for this "
      "case.");
  add("cache-max-num-entries,k",
      optionFactory.getProgramOption<&RuntimeParameters::cacheMaxNumEntries_>(),
      "Maximum number of entries in the cache. If exceeded, remove "
      "least-recently used non-pinned entries from the cache. Note that "
      "this condition and the size limit specified via --cache-max-size "
      "both have to hold (logical AND).");
  add("no-patterns,P", po::bool_switch(&config.noPatterns_),
      "Disable the use of patterns. If disabled, the special predicate "
      "`ql:has-predicate` is not available.");
  add("no-metrics-log", po::bool_switch(&noMetricsLog),
      "Disable the per-query metrics log. By default a JSONL log of query "
      "start/end events is written next to the index files "
      "(`<index-basename>.metrics-log.jsonl`).");
  add("no-resource-usage-log", po::bool_switch(&noResourceUsageLog),
      "Disable the resource-usage log. By default a TSV log is written next to "
      "the index files (`<index-basename>.server.resource-usage-log.tsv`). "
      "Each row holds the RSS, CPU and disk I/O of the server, the "
      "system-wide I/O stall (Linux only) and the ID of a running index "
      "rebuild.");
  add("resource-usage-interval-s",
      po::value(&resourceUsageIntervalS)->default_value(2),
      "The sampling interval of the resource-usage log in seconds.");
  add("text,t", po::bool_switch(&config.loadTextIndex_),
      "Also load the text index. The text index must have been built before "
      "using `qlever-index` with options `-d` and `- w`.");
  add("index-description",
      po::value<std::string>()->notifier(
          [&config](const std::string& d) { config.indexDescription_ = d; }),
      "A description of the index (typically the dataset and its version). "
      "It is returned by the API (`cmd=stats`, field `name-index`), which is "
      "used, for example, by the QLever UI. Can also be changed while the "
      "server is running, via the `index-description` API command.");
  add("text-description",
      po::value<std::string>()->notifier(
          [&config](const std::string& d) { config.textDescription_ = d; }),
      "A description of the text index, analogous to `--index-description` "
      "(field `name-text-index`).");
  add("only-pso-and-pos-permutations,o",
      po::bool_switch(&config.onlyPsoAndPos_),
      "Deprecated, use `--permutations PSO POS` instead. Only load the PSO "
      "and POS permutations. This makes queries with predicate variables "
      "very slow.");
  add("permutations", po::value(&config.permutations_)->multitoken(),
      "Only load the given permutations, e.g. `PSO POS SPO OSP` "
      "(case-insensitive). The list must contain PSO and POS, and the index "
      "must have all the permutations in the list. By default, all "
      "permutations of the index are loaded. Queries for which none of the "
      "loaded permutations is a good fit are evaluated with a full scan and a "
      "filter and can be very slow. A rebuild of the index only writes the "
      "loaded permutations, so the rebuilt index no longer has the others.");
  add("default-query-timeout,s",
      optionFactory
          .getProgramOption<&RuntimeParameters::defaultQueryTimeout_>(),
      "Set the default timeout in seconds after which queries are cancelled"
      "automatically.");
  add("service-max-value-rows,S",
      optionFactory
          .getProgramOption<&RuntimeParameters::serviceMaxValueRows_>(),
      "The maximal number of result rows to be passed to a SERVICE operation "
      "as a VALUES clause to optimize its computation.");
  add("throw-on-unbound-variables",
      optionFactory
          .getProgramOption<&RuntimeParameters::throwOnUnboundVariables_>(),
      "If set to true, the queries that use GROUP BY, BIND, or ORDER BY with "
      "variables that are unbound in the query throw an exception. These "
      "queries technically are allowed by the SPARQL standard, but typically "
      "are the result of typos and unintended by the user");
  add("request-body-limit",
      optionFactory.getProgramOption<&RuntimeParameters::requestBodyLimit_>(),
      "Set the maximum size for the body of requests the server will process. "
      "Set to zero to disable the limit.");
  add("cache-service-results",
      optionFactory
          .getProgramOption<&RuntimeParameters::cacheServiceResults_>(),
      "SERVICE is not cached because we have to assume that any remote "
      "endpoint might change at any point in time. If you control the "
      "endpoints, you can override this setting. This will disable the sibling "
      "optimization where VALUES are dynamically pushed into `SERVICE`.");
  add("persist-updates", po::bool_switch(&config.persistUpdates_),
      "If set, then SPARQL UPDATES will be persisted on disk. Otherwise they "
      "will be lost when the engine is stopped");
  add("read-from-blob-file",
      po::value<std::string>()->notifier([&config](const std::string& f) {
        config.compressedBlobFilename_ = f;
      }),
      "Do not load the index from the files with the given index basename, but "
      "from the compressed blob in the given file (which contains the "
      "vocabulary and the named result cache, see "
      "`Qlever::serializeVocabAndNamedCacheToCompressedBlob`). This mode is "
      "only meant for serving a fixed set of precomputed results: the blob "
      "contains no permutations, so only queries that read from the named "
      "result cache (`SERVICE ql:cached-result-with-name-...`) or that need no "
      "triples at all can be answered. Updates, materialized views, and index "
      "rebuilds are not supported, so this option cannot be combined with "
      "`--persist-updates`, `--text`, an automatic `--rebuild-index-strategy`, "
      "or `--preload-materialized-views`. The `--index-basename` is still "
      "required, it determines the names of the log files.");
  add("rebuild-index-strategy",
      po::value<std::string>(&rebuildIndexStrategy)->default_value("manual"),
      "When to rebuild the index from the current data (including updates). "
      "\"manual\" (the default): only when explicitly requested via the "
      "`cmd=rebuild-index` HTTP request. \"automatic:min:max:fraction\": "
      "additionally trigger a rebuild automatically in the background after "
      "an update, once the number of delta triples (inserted plus deleted) "
      "reaches the given `fraction` (a number greater than 0) of the number "
      "of index triples, but never below `min` and always at `max` (e.g. "
      "\"automatic:10000:1000000:0.1\").");
  add("rebuild-keep-previous-index-dirs",
      po::value(&config.keepPreviousIndexDirs_)
          ->default_value(qlever::KeepPreviousIndexDirs::OriginalAndMostRecent),
      "Which `previous.*` index directories to keep after a successful index "
      "rebuild, manual or automatic (each rebuild moves the index that was "
      "served so far into such a directory): \"all\" (keep all of them), "
      "\"none\" (delete all of them), \"original-only\" (keep only the "
      "oldest), \"most-recent-only\" (keep only the most recently created), "
      "or \"original-and-most-recent\" (the default, keep both). The choices "
      "and the default are the same as for the `--keep-previous-index-dirs` "
      "option of the `qlever rebuild-index` command, which applies the same "
      "policy on the client side.");
  add("syntax-test-mode",
      optionFactory.getProgramOption<&RuntimeParameters::syntaxTestMode_>(),
      "Make several query patterns that are syntactially valid, but otherwise "
      "erroneous silently into empty results (e.g. LOAD or SERVICE requests to "
      "nonexisting endpoints). This mode should only be used for running the "
      "syntax tests from the W3C SPARQL 1.1 test suite.");
  add("enable-prefilter-on-index-scans",
      optionFactory
          .getProgramOption<&RuntimeParameters::enablePrefilterOnIndexScans_>(),
      "If set to false, the prefilter procedures for FILTER expressions are "
      "disabled.");
  add("spatial-join-max-num-threads",
      optionFactory
          .getProgramOption<&RuntimeParameters::spatialJoinMaxNumThreads_>(),
      "The maximum number of threads to be used for spatial join processing. "
      "If this option is set to `0`, the number of CPU threads will be used.");
  add("spatial-join-prefilter-max-size",
      optionFactory
          .getProgramOption<&RuntimeParameters::spatialJoinPrefilterMaxSize_>(),
      "The maximum size in square coordinates of the aggregated bounding box "
      "of the smaller join partner in a spatial join, such that prefiltering "
      "will be employed. To disable prefiltering for non-point geometries, set "
      "this option to 0.");
  add("materialized-view-writer-memory",
      optionFactory.getProgramOption<
          &RuntimeParameters::materializedViewWriterMemory_>(),
      "Memory limit for sorting rows during the writing of materialized "
      "views.");
  add("preload-materialized-views,l",
      po::value<std::vector<std::string>>(&config.preloadMaterializedViews_)
          ->multitoken(),
      "The names of materialized views to be loaded automatically on server "
      "start (this option takes an arbitrary number of arguments).");
  add("enable-materialized-view-query-rewrite",
      optionFactory.getProgramOption<
          &RuntimeParameters::enableMaterializedViewQueryRewrite_>(),
      "If set to true, loaded materialized views will be considered as "
      "alternative query plans for certain supported query patterns.");
  add("service-allowed-iri-prefixes",
      optionFactory
          .getProgramOption<&RuntimeParameters::serviceAllowedIriPrefixes_>()
          ->multitoken(),
      "IRI prefixes that are allowed as SERVICE endpoints (this option takes "
      "an arbitrary number of arguments). If none are given (the default), all "
      "IRIs are allowed. If given, SERVICE requests to IRIs not matching any "
      "prefix are rejected. To disable all federated queries, set this option "
      "to an invalid IRI prefix like `-`. Magic services (for example spatial "
      "search or materialized views) are never affected.");
  auto logLevelDescription = absl::StrCat(
      "Runtime log level: FATAL, ERROR, WARN, INFO, DEBUG, TIMING, or TRACE. "
      "Default is INFO. The compile-time level (",
      LogLevel{ad_utility::compileTimeLogLevel}.toString(),
      ") applies as an upper bound — messages above it are never emitted "
      "regardless of this setting.");
  add("log-level",
      optionFactory.getProgramOption<&RuntimeParameters::logLevel_>(),
      logLevelDescription.c_str());
  add("construct-deduplication",
      optionFactory
          .getProgramOption<&RuntimeParameters::constructDeduplication_>(),
      R"("Controls deduplication of triples in CONSTRUCT query results. "
      "\"none\" (default): no deduplication, every triple is emitted. "
      "\"full\": a triple is emitted at most once across the entire result. "
      "\"lru:N\" (positive integer N): deduplicate against the N most "
      "recently used unique triples, with one cache shared across all "
      "template triples (bounded memory, partial deduplication).")");
  add("enable-metrics", po::bool_switch(&metricsEnabled)->default_value(false),
      "Enable metrics collection and expose a Prometheus /metrics endpoint on "
      "the main server port. Accessing the endpoint requires a valid access "
      "token.");
  std::vector<std::string> runtimeParameterAssignments;
  add("set-runtime-parameter",
      po::value<std::vector<std::string>>(&runtimeParameterAssignments)
          ->composing(),
      "Set any runtime parameter at startup, in the form <name>=<value>, for "
      "example `--set-runtime-parameter default-query-timeout=300s`. Can be "
      "given multiple times. Use `--set-runtime-parameter help` to list all "
      "runtime parameters together with their default values. The parameters "
      "can also be changed while the server is running, via the API. If a "
      "parameter can also be set by one of the dedicated options above, the "
      "value given here wins.");
  // Deprecated alias for `--memory-for-queries` (the historical name of that
  // option), kept so that existing scripts continue to work. Deliberately not
  // part of `options`, so it does not show up in the help message. It is
  // applied after `po::notify` below, which sets `memory-for-queries` to its
  // default value.
  po::options_description deprecatedOptions;
  deprecatedOptions.add_options()("memory-max-size",
                                  po::value<ad_utility::MemorySize>(),
                                  "Deprecated alias for --memory-for-queries.");
  po::options_description allOptions;
  allOptions.add(options).add(deprecatedOptions);

  po::variables_map optionsMap;

  try {
    po::store(po::parse_command_line(argc, argv, allOptions), optionsMap);
    if (optionsMap.count("memory-max-size") &&
        !optionsMap["memory-for-queries"].defaulted()) {
      throw std::runtime_error{
          "Specify either --memory-for-queries or its deprecated alias "
          "--memory-max-size, but not both"};
    }
    if (optionsMap.count("set-runtime-parameter") &&
        ad_utility::contains(
            optionsMap["set-runtime-parameter"].as<std::vector<std::string>>(),
            std::string_view{"help"})) {
      std::cout << "Available runtime parameters and their default values:\n";
      auto parameters = globalRuntimeParameters.rlock()->toMap();
      auto keys = globalRuntimeParameters.rlock()->getKeys();
      for (const auto& name : keys) {
        std::cout << "  " << name << " = " << parameters.at(name) << '\n';
      }
      return EXIT_SUCCESS;
    }
    if (optionsMap.count("help")) {
      std::cout << options << '\n';
      return EXIT_SUCCESS;
    }
    if (optionsMap.count("version")) {
      std::cout << argv[0] << " " << qlever::version::ProjectVersion << '\n';
      return EXIT_SUCCESS;
    }
    po::notify(optionsMap);
    if (optionsMap.count("memory-max-size")) {
      AD_LOG_WARN << "The option --memory-max-size is deprecated, use "
                     "--memory-for-queries instead"
                  << std::endl;
      setRuntimeParameter<&RuntimeParameters::memoryForQueries_>(
          optionsMap["memory-max-size"].as<ad_utility::MemorySize>());
    }
  } catch (const std::exception& e) {
    std::cerr << "Error in command-line argument: " << e.what() << '\n';
    std::cerr << options << '\n';
    return EXIT_FAILURE;
  }

  AD_LOG_INFO << EMPH_ON << "QLever server " << qlever::version::ProjectVersion
              << ", compiled on " << qlever::version::DatetimeOfCompilation
              << " using git hash " << qlever::version::GitShortHash << EMPH_OFF
              << std::endl;

  // Apply the `--set-runtime-parameter` assignments. This runs after
  // `po::notify` above, so for parameters that can also be set by a dedicated
  // option (like `--service-max-redirects`), the value given here wins. A bad
  // name or value fails the startup with a readable message, before the index
  // is loaded.
  for (const auto& assignment : runtimeParameterAssignments) {
    try {
      globalRuntimeParameters.wlock()->setFromAssignment(assignment);
    } catch (const std::exception& e) {
      AD_LOG_ERROR << "Invalid argument to --set-runtime-parameter: "
                   << e.what() << std::endl;
      return EXIT_FAILURE;
    }
    AD_LOG_INFO << "Runtime parameter set from the command line: " << assignment
                << std::endl;
  }

  // The memory limit is bound to the runtime parameter `memory-for-queries`
  // (settable via `-m` and `--set-runtime-parameter` alike), from which the
  // engine constructs its allocator.
  config.memoryLimit_ =
      getRuntimeParameter<&RuntimeParameters::memoryForQueries_>();

  // Read the proxy for outgoing requests (`SERVICE` and `LOAD`) from the
  // environment. We do this eagerly so that a malformed proxy URL fails the
  // startup with a readable message, instead of only surfacing on the first
  // federated query. Only log if a proxy is actually configured, to not add
  // noise for the common case.
  try {
    const auto& proxy = ad_utility::httpProxy::globalProxy();
    if (proxy.has_value()) {
      AD_LOG_INFO << "Proxy for outgoing HTTP requests: "
                  << proxy->asStringForLogging() << std::endl;
    }
    // The uppercase `HTTP_PROXY` is deliberately ignored (following `curl`,
    // see `HttpProxyConfig.h`), but silently doing so would be confusing, so
    // leave a hint.
    if (ad_utility::httpProxy::uppercaseHttpProxyIsSetButIgnored()) {
      AD_LOG_INFO << "The environment variable `HTTP_PROXY` (uppercase) is "
                     "set, but deliberately ignored; use the lowercase "
                     "`http_proxy` to configure a proxy for outgoing requests"
                  << std::endl;
    }
  } catch (const std::exception& e) {
    AD_LOG_ERROR << "Invalid value of the `http_proxy` environment variable: "
                 << e.what() << std::endl;
    return EXIT_FAILURE;
  }

  // Resolve the `--rebuild-index-strategy` option. A bad value fails the
  // startup with a readable message, before the index is loaded.
  try {
    config.rebuildIndexStrategy_ =
        qlever::RebuildIndexStrategy::parse(rebuildIndexStrategy);
  } catch (const std::exception& e) {
    AD_LOG_ERROR << "Invalid argument to --rebuild-index-strategy: " << e.what()
                 << std::endl;
    return EXIT_FAILURE;
  }
  if (config.rebuildIndexStrategy_.has_value()) {
    AD_LOG_INFO << "Automatic index rebuild enabled (--rebuild-index-strategy "
                << rebuildIndexStrategy << ")" << std::endl;
  }

  // The `--rebuild-keep-previous-index-dirs` option is parsed directly into
  // `config.keepPreviousIndexDirs_` (a bad value fails the startup with a
  // readable message, via the `validate` hook in `EnumWithStrings.h`).
  if (config.keepPreviousIndexDirs_ != qlever::KeepPreviousIndexDirs::All) {
    AD_LOG_INFO << "Cleanup of previous index directories after each rebuild "
                   "enabled (--rebuild-keep-previous-index-dirs "
                << config.keepPreviousIndexDirs_ << ")" << std::endl;
  }

  try {
    // Samples RSS and CPU usage, starting before the index is loaded.
    ad_utility::ResourceMonitor resourceMonitor;
    if (!noResourceUsageLog) {
      resourceMonitor.start(config.baseName_ + ".server.resource-usage-log.tsv",
                            ad_utility::ResourceMonitor::Mode::Append,
                            std::chrono::seconds{resourceUsageIntervalS});
    }
    auto metricsReader = ad_utility::metrics::initialize(metricsEnabled);
    Server server(port, numSimultaneousQueries, std::move(accessToken), config,
                  noAccessCheck, std::move(metricsReader),
                  resourceMonitor.indexRebuildIdTracker());
    // Per-query jsonl metrics log, written next to the index files. On by
    // default; `--no-metrics-log` opts out.
    if (!noMetricsLog) {
      server.configureQueryEventLog(config.baseName_ + ".metrics-log.jsonl");
    }
    server.run();
  } catch (const std::exception& e) {
    // Reached if opening the metrics log fails; server.run() otherwise
    // handles its own exceptions.
    AD_LOG_ERROR << e.what() << std::endl;
    return 1;
  }
  // This should also never be reached as the server threads are not supposed
  // to terminate.
  return 2;
}
