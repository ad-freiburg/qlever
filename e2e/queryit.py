#!/usr/bin/env python3
"""
QLever Query Tool for End2End Testing
"""

import functools
import sys
import urllib.parse
import urllib.request
from typing import Dict, Any, List
import json
import yaml
import icu


class ErrorReportingHandler(urllib.request.BaseHandler):
    """
    Error handler for urllib. That doesn't throw an exception on requests with status code != 2xx.
    The request url is instead logged to stdout.
    """
    handler_order = 400  # Move this handler before the default error handler

    # which throws exceptions.

    def http_error_default(self, req, fp, code, msg, hdrs):
        if code != 200:
            eprint(f"Status {code} for {req.full_url}")
            eprint(f"Message {msg} headers {hdrs}")
            eprint(fp.read())
            return fp


class Color:
    """
    Enum-like class for storing ANSI Color Codes
    """
    HEADER = '\033[95m'
    OKBLUE = '\033[94m'
    OKGREEN = '\033[92m'
    WARNING = '\033[93m'
    FAIL = '\033[91m'
    ENDC = '\033[0m'
    BOLD = '\033[1m'
    UNDERLINE = '\033[4m'


def eprint(*args, color=Color.FAIL, **kwargs):
    sys.stdout.write(color)
    print(*args, **kwargs)
    print(Color.ENDC)


def exec_query(endpoint_url: str, sparql: str, action,
               max_send: int = 5000) -> [None, Dict[str, Any]]:
    """
    Execute a single SPARQL query against the given endpoint
    """
    params = urllib.parse.urlencode({'query': sparql, 'send': max_send, 'action': action})
    url_suffix = '/?' + params
    request = urllib.request.Request(endpoint_url + url_suffix)
    conn = urllib.request.urlopen(request)
    if conn.status != 200:
        eprint("Error executing SPARQL Query: ", sparql)
        return None
    return json.load(conn)


def check_keys_in_result(result: Dict[str, Any], required_keys: List[str]) -> bool:
    for key in required_keys:
        if key not in result:
            eprint('QLever Result is missing "%s" field' % key)
            return False
    return True


def check_structure_qlever_json(result: Dict[str, Any]) -> bool:
    """
    Checks a QLever Result object for sanity
    """
    return check_keys_in_result(result, ['query', 'status', 'resultsize', 'selected', 'res'])


def check_structure_sparql_json(result: Dict[str, Any]) -> bool:
    """
    Checks a sparql-results+json object for sanity
    """
    if not check_keys_in_result(result, ['head', 'results']):
        return False
    if not check_keys_in_result(result['head'], ['vars']):
        return False
    if not check_keys_in_result(result['results'], ['bindings']):
        return False
    return True


def check_row_sparql_json(variables: List[str], gold_row: List[Any],
                          actual_row: Dict[str, any], epsilon=0.1) -> bool:
    """
    Test if gold_row and actual_row match. For floats we allow an epsilon
    difference. If a gold_row cell is None it is ignored.
    Returns True if they match
    """
    for i, gold in enumerate(gold_row):
        if gold is None:
            continue
        var = variables[i]
        # TODO<joka921> Once we have completely eliminated the redundant TEXT(?var) syntax from qlever,
        # these additional oddities can be removed.
        if var not in actual_row and var.startswith("TEXT(?"):
            var = var[6:-1]
        if var not in actual_row:
            return False
        actual = actual_row[var]
        # from literals only take the part in quotes stripping
        # the quotes and any "^^xsd:type hints.
        # This allows us to ignore double quoting trouble in checks
        target_type = "literal"
        if isinstance(gold, str) and gold.startswith('<'):
            target_type = "uri"
            gold = gold[1:-1]
        if not actual["type"] == target_type:
            return False
        if isinstance(gold, bool):
            matches = actual["value"] == str(gold).lower()
            # TODO<joka921> should we also check the datatypes? this is also not done for the qlever_json
        elif isinstance(gold, int):
            matches = int(actual["value"]) == gold
        elif isinstance(gold, float):
            matches = abs(gold - float(actual["value"])) <= epsilon
        else:
            matches = gold == actual["value"]

        if not matches:
            return False
    return True


def check_row_qlever_json(gold_row: List[Any],
                          actual_row: List[Any], epsilon=0.1) -> bool:
    """
    Test if gold_row and actual_row match. For floats we allow an epsilon
    difference. If a gold_row cell is None it is ignored.
    Returns True if they match
    """
    if len(gold_row) != len(actual_row):
        return False
    for i, gold in enumerate(gold_row):
        if gold is None:
            continue
        actual = actual_row[i]
        # from literals only take the part in quotes stripping
        # the quotes and any "^^xsd:type hints.
        # This allows us to ignore double quoting trouble in checks
        if actual and actual[0] == '"':
            actual = actual[1:actual.rfind('"')]
        matches = False
        try:
            if isinstance(gold, bool):
                    matches = actual == str(gold).lower()
            elif isinstance(gold, int):
                matches = int(actual) == gold
            elif isinstance(gold, float):
                matches = abs(gold - float(actual)) <= epsilon
            else:
                matches = gold == actual
        except:
            matches = False

        if not matches:
            return False
    return True


def quotes_inner(quoted: str) -> str:
    """
    For a string containing a quoted part returns the inner part
    """
    left_quote = quoted.find('"')
    right_quote = quoted.rfind('"')
    if right_quote < 0:
        right_quote = len(quoted)
    return quoted[left_quote + 1:right_quote]


def string_sort_key(collator: icu.Collator, value: str,
                    strip_iri_closing_bracket: bool) -> bytes:
    """
    The ICU sort key of `value`. If `strip_iri_closing_bracket` is true, IRIs
    are compared without their closing `>` (as QLever does for indexes with
    the critical setting `vocabulary-order` = `codepoint`), so that an IRI
    comes before all IRIs it is a prefix of.
    """
    if (strip_iri_closing_bracket and value.startswith('<')
            and value.endswith('>')):
        value = value[:-1]
    return collator.getSortKey(value)


def iris_sorted_without_closing_bracket(index_config_path: str) -> bool:
    """
    Return true iff the index with the given configuration file
    (`<index>.meta-data.json`) compares IRIs without their closing `>`.
    Indexes built before this setting existed do not have it.
    """
    with open(index_config_path) as config_file:
        setting = json.load(config_file).get('critical-settings', {}).get(
            'vocabulary-order', {})
        return setting.get('value') == 'codepoint'


def test_check(check_dict: Dict[str, Any], result: Dict[str, Any],
               strip_iri_closing_bracket: bool = False) -> bool:
    """
    Test if the named result check holds. Returns True if it does
    """

    collator = icu.Collator.createInstance(icu.Locale('de_DE.UTF-8'))
    res = result['res']
    for check, value in check_dict.items():
        if check == 'num_rows':
            if len(res) != int(value):
                eprint("num_rows check failed:\n" +
                       "\texpected %r, got %r" %
                       (value, len(res)))
                return False
        elif check == 'num_cols':
            for row in res:
                if len(row) != int(value):
                    eprint("num_cols check failed:\n" +
                           "\texpected %r, got %r, row: %s" %
                           (value, len(row), json.dumps(row)))
                    return False
        elif check == 'selected':
            if value != result['selected']:
                eprint("selected check failed:\n" +
                       "\texpected %r, got %r" %
                       (value, result['selected']))
                return False
        elif check == 'res':
            gold_res = value
            if len(gold_res) != len(res):
                eprint("res check failed:\n" +
                       "\texpected number of rows: %r" % len(gold_res) +
                       "\tdoes not match actual: %r" % len(value))
                return False
            for i, gold_row in enumerate(gold_res):
                actual_row = res[i]
                if not check_row_qlever_json(gold_row, actual_row):
                    eprint("res check failed:\n" +
                           "\tat row %r" % i +
                           "\texpected %r, got %r" %
                           (gold_row, actual_row))
                    return False
        elif check == 'contains_row':
            found = False
            gold_row = value
            for actual_row in res:
                if check_row_qlever_json(gold_row, actual_row):
                    found = True
                    break
            if not found:
                eprint("contains_row check failed:\n" +
                       "\tdid not find %r" % gold_row)
                print("Printing the first 10 rows of the result:")
                for row in res[:10]:
                    print(row)
                return False
        elif check == 'contains_warning':
            for requested_warning in value:
                found = False
                for actual_warning in result["warnings"]:
                    if actual_warning.find(requested_warning):
                        found = True
                        break
                if not found:
                    eprint("contains_warning check failed:\n" +
                           "\tdid not find %r" % requested_warning)
                    eprint("actual warnings:", result["warnings"])
                    return False
        elif check.startswith('order_'):
            try:
                direction, var = value['dir'], value['var']
                col_type = check.split('_')[1]
                col_idx = result['selected'].index(var)
                for row_idx in range(1, len(res)):
                    previous = res[row_idx - 1][col_idx]
                    current = res[row_idx][col_idx]
                    if col_type == 'numeric':
                        previous_value = float(quotes_inner(previous))
                        current_value = float(quotes_inner(current))
                    elif col_type == 'string':
                        previous_value = string_sort_key(
                            collator, previous, strip_iri_closing_bracket)
                        current_value = string_sort_key(
                            collator, current, strip_iri_closing_bracket)
                    if direction.lower() == 'asc' and previous_value > current_value:
                        eprint('{} check failed:\n\tnot ascending for {} and {}'.format(check, previous, current))
                        return False
                    if direction.lower() == 'desc' and previous_value < current_value:
                        eprint('{} check failed:\n\tnot descending for {} and {}'.format(check, previous, current))
                        return False
            except ValueError as ex:
                eprint('{} check failed:\n\t'.format(check) + str(ex))
                return False

    return True


def test_check_sparql_json(check_dict: Dict[str, Any], result: Dict[str, Any]) -> bool:
    """
    Test if the named result check holds. Returns True if it does
    """

    collator = icu.Collator.createInstance(icu.Locale('de_DE.UTF-8'))
    res = result['results']['bindings']
    for check, value in check_dict.items():
        if check == 'num_rows':
            if len(res) != int(value):
                eprint("num_rows check failed:\n" +
                       "\texpected %r, got %r" %
                       (value, len(res)))
                return False
        elif check == 'num_cols':
            # undefined variables don't create bindings,
            # so this check is not really possible for the
            # sparql json
            pass
        elif check == 'selected':
            # The startswith check is needed because of the SCORE(?t) and TEXT(?)
            # TODO<joka921> Remove the startswith as soon as we have removed these
            # variables from QLever
            value = [v[1:] if v.startswith("?") else v for v in value]
            if value != result['head']['vars']:
                eprint("selected check failed:\n" +
                       "\texpected %r, got %r" %
                       (value, result['head']['vars']))
                return False
        elif check == 'res':
            gold_res = value
            if len(gold_res) != len(res):
                eprint("res check failed:\n" +
                       "\texpected number of rows: %r" % len(gold_res) +
                       "\tdoes not match actual: %r" % len(value))
                return False
            for i, gold_row in enumerate(gold_res):
                actual_row = res[i]
                if not check_row_sparql_json(result["head"]["vars"], gold_row, actual_row):
                    eprint("res check failed:\n" +
                           "\tat row %r" % i +
                           "\texpected %r, got %r" %
                           (gold_row, actual_row))
                    return False
        elif check == 'contains_row':
            found = False
            gold_row = value
            for actual_row in res:
                if check_row_sparql_json(result["head"]["vars"], gold_row, actual_row):
                    found = True
                    break
            if not found:
                eprint(result["head"]["vars"])
                eprint("contains_row check failed:\n" +
                       "\tdid not find %r" % gold_row)
                return False
        elif check == 'contains_warning':
            # currently the sparql_json contains no warnings
            # TODO<joka921> is there any harm in adding them?
            pass
        elif check.startswith('order_'):
            # The order is already checked with the qlever_json checks.
            pass

    return True


def query_checks(query: Dict[str, Any],
                 result: Dict[str, Any], test_check_method) -> bool:
    """
    Tests the checks specified in the query
    """
    if not 'checks' in query:
        return True
    passed = True
    checks = query['checks']
    for check in checks:
        if not test_check_method(check, result):
            passed = False
    return passed


def print_qlever_result(result: Dict[str, Any]) -> None:
    """
    Prints a QLever Result to stdout
    """
    eprint(json.dumps(result))


def main() -> None:
    """
    Run QLever queries stored in a YAML file against a QLever instance
    """
    if len(sys.argv) not in (3, 4):
        eprint("Usage: ", sys.argv[0],
               "<yaml_in> <qlever_endpoint_url> [<index_meta_data_json>]")
        sys.exit(1)

    inpath = sys.argv[1]
    endpoint_url = sys.argv[2]
    # Without the configuration of the index, assume the legacy order of the
    # vocabulary (the default of `qlever-index`).
    strip_iri_closing_bracket = (len(sys.argv) == 4 and
                                 iris_sorted_without_closing_bracket(
                                     sys.argv[3]))
    qlever_json_check = functools.partial(
        test_check, strip_iri_closing_bracket=strip_iri_closing_bracket)
    error_detected = False
    # Setup urllib to handle non 2xx status codes gracefully.
    opener = urllib.request.build_opener(ErrorReportingHandler())
    urllib.request.install_opener(opener)
    with open(inpath, 'rb') if inpath != '-' else sys.stdin as infile:
        yaml_tree = yaml.safe_load(infile)
        queries = yaml_tree['queries']
        for query in queries:
            query_name = query['query']
            query_type = query['type']
            query_sparql = query['sparql']
            print(Color.HEADER + 'Trying: ', query_name,
                  '(%s)' % query_type + Color.ENDC)
            sys.stdout.flush()
            result = exec_query(endpoint_url, query_sparql, action="qlever_json_export")

            # common code for the error case
            def set_error():
                nonlocal error_detected
                nonlocal query_sparql
                print('SPARQL:', query_sparql)
                error_detected = True

            if not result:
                set_error()
                # A print was already done in exec_query()
                print_qlever_result(result)
                continue

            if not check_structure_qlever_json(result):
                set_error()
                print_qlever_result(result)
                continue

            if result['status'] != 'OK':
                set_error()
                eprint('QLever Result "status" is not "OK"')
                print_qlever_result(result)
                continue

            if not query_checks(query, result, qlever_json_check):
                set_error()
                continue

            result = exec_query(endpoint_url, query_sparql, action="sparql_json_export")
            if not result:
                # A print was already done in exec_query()
                set_error()
                print_qlever_result(result)
                continue

            if not check_structure_sparql_json(result):
                set_error()
                print_qlever_result(result)
                continue

            if not query_checks(query, result, test_check_sparql_json):
                set_error()
                continue

    if error_detected:
        print(Color.FAIL + 'Query tool found errors!' + Color.ENDC)
        sys.exit(2)

    print(Color.OKGREEN + 'Query tool did not find errors, search harder!' + Color.ENDC)


if __name__ == '__main__':
    main()
