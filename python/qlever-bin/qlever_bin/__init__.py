"""The binaries of QLever (`qlever-index`, `qlever-server`, and
`qlever-upgrade-index`) for pip.

The `qlever` command-line tool calls `binary_path` to find them.
"""

import os
import sys
from pathlib import Path

PACKAGE_DIR = Path(__file__).parent

__version__ = (PACKAGE_DIR / "VERSION").read_text().strip()


def binary_path(name: str) -> str:
    """Return the path of the bundled binary with the given name."""
    return str(PACKAGE_DIR / "bin" / name)


def _exec_binary(name: str) -> None:
    # Replace this Python process with the binary, so that signals, input,
    # output, and the exit code go to and from the binary directly.
    os.execv(binary_path(name), [name] + sys.argv[1:])


def run_index() -> None:
    """Run the bundled `qlever-index` (the console script of that name)."""
    _exec_binary("qlever-index")


def run_server() -> None:
    """Run the bundled `qlever-server` (the console script of that name)."""
    _exec_binary("qlever-server")


def run_upgrade_index() -> None:
    """Run the bundled `qlever-upgrade-index` (the console script of that
    name)."""
    _exec_binary("qlever-upgrade-index")
