"""Every file of `src/libutil-tests` has a port or a reason, and so does every file of its data (nixidae/nixidae#1693).

A port module names its file in `SOURCE` and its data files in `DATA`. A file with no counterpart in pynixd is in
`WHOLE_FILE` here, with its reason and the number of cases of each fixture, so a case Nix adds or removes there
fails this test.
"""

from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING

import pytest

from tests._conftest.nix_golden import gtest_cases, nix_src, unit_test_data
from tests.root import test_nix_golden_root_delete_path as root_delete_path
from tests.unit import (
    test_nix_golden_archive as archive,
    test_nix_golden_base_n as base_n,
    test_nix_golden_compression as compression,
    test_nix_golden_delete_path as delete_path,
    test_nix_golden_file_system as file_system,
    test_nix_golden_fs_sink as fs_sink,
    test_nix_golden_git as git,
    test_nix_golden_hash as hash_,
    test_nix_golden_local_keys as local_keys,
    test_nix_golden_logging as logging,
    test_nix_golden_serialise as serialise,
    test_nix_golden_source_accessor as source_accessor,
    test_nix_golden_topo_sort as topo_sort,
    test_nix_golden_url as url,
    test_nix_golden_util as util,
)

if TYPE_CHECKING:
    from types import ModuleType

ROOT = "libutil-tests"

PORTS: list[ModuleType] = [
    archive,
    base_n,
    compression,
    delete_path,
    file_system,
    fs_sink,
    git,
    hash_,
    local_keys,
    logging,
    serialise,
    source_accessor,
    topo_sort,
    url,
    util,
    root_delete_path,
]
"""`root_delete_path` runs in the root suite: its cases need root."""

CONTAINER = "a C++ container or memory type; pynixd uses Python's own"
OS = "a C++ wrapper of an OS call; pynixd calls `os`, `socket` and anyio's processes"
STRINGS = (
    "C++ string helpers; pynixd uses Python's `str` methods. It splits an SSH command with `shlex`, as the shell "
    "that runs the command does, not with `shellSplitString`"
)
C_API = "the C API, which pynixd does not bind"
EVALUATOR = "a type of the evaluator or the fetchers; pynixd evaluates nothing and fetches no source"
MEMORY_ACCESSOR = (
    "`MemorySourceAccessor` is an in-memory file tree of the evaluator and the tests; pynixd has none, and reads and "
    "writes no file tree as JSON"
)
CLIENT = "a helper of the nix client's output; pynixd prints no such output"
NAR_LISTING = "pynixd writes no NAR listing: nixidae/nixidae#1703"
FUZZ = "a libFuzzer harness that asserts nothing beyond not crashing; pynixd's parsers run under hypothesis instead"
CANON_PATH = (
    "`CanonPath` and its kin name a file inside a source accessor or below a directory; pynixd names a file inside a "
    "NAR by its bytes (`nar_fs`)"
)
FILENAME = (
    "a C++ type for one file name, checked where it is made; pynixd checks a NAR entry's name where `nar_parse` reads "
    "it, which the cases of `archive.cc` port"
)
FORMAT = (
    "Nix's format engine (`fmt`, `HintFmt`, `FormatString`); pynixd builds each message with an f-string and "
    "`hintfmt.magenta`, so it has no format string to check"
)

WHOLE_FILE: dict[str, tuple[str, dict[str, int]]] = {
    "alignment.cc": (
        "pointer alignment arithmetic; Python has no raw memory",
        {"alignUp": 2, "alignUpOverflowTest": 3},
    ),
    "args.cc": (
        "`parseShebangContent` reads the arguments of a `#!nix` script, which the nix client runs",
        {"parseShebangContent": 14},
    ),
    "bump-memory-resource.cc": (CONTAINER, {"BumpMemoryResource": 1}),
    "canon-path.cc": (CANON_PATH, {"CanonPath": 8}),
    "canon-path-shared.cc": (CANON_PATH, {"CanonicalPath": 13, "CanonicalPathHomomorphism": 7}),
    "os-canon-path.cc": (CANON_PATH, {"OsCanonPath": 15}),
    "filename.cc": (FILENAME, {"Filename": 3, "FilenameView": 3}),
    "filename-shared.cc": (FILENAME, {"CanonicalFilename": 5}),
    "os-filename.cc": (FILENAME, {"OsFilename": 6}),
    "error.cc": (
        "`SystemError::is` matches a C++ `std::error_condition`; pynixd matches `OSError.errno` or its subclass",
        {"SystemError": 1},
    ),
    "fmt.cc": (FORMAT, {"formatArgumentCount": 1, "FormatString": 1, "fmt": 2, "HintFmt": 4, "warn": 1, "SysError": 2}),
    "tarfile.cc": (
        "`TarArchive` wraps libarchive over Nix's coroutine sources: an unwind through a coroutine, a stream a sink "
        "pulls, a read error at open; pynixd's `builtin:unpack-channel` reads its tarball with Python's `tarfile`",
        {"TarArchive": 3},
    ),
    "darwin/file-system.cc": (
        "Darwin as root: `deletePath` under a sandbox profile that denies a mode change (App Management); pynixd's "
        "suites run on Linux guests, so `overrides_directory_modes` takes the uid-0 rule of Darwin untested",
        {"RootDeletePath": 2},
    ),
    "checked-arithmetic.cc": ("Python integers do not overflow", {"RC_GTEST_PROP_WITH_PARAMS": 8, "Checked": 1}),
    "chunked-vector.cc": (CONTAINER, {"ChunkedVector": 6}),
    "closure.cc": (
        "pynixd has no generic `computeClosure`",
        {"closure": 2},
    ),
    "config.cc": (
        "pynixd has no settings registry: it reads Nix's settings from `nix config show --json`, and `NixConfig` only "
        "renders `nix.conf`",
        {"Config": 24},
    ),
    "current-process.cc": (OS, {"getSelfExe": 1}),
    "environment-variables.cc": (
        OS,
        {"setEnv": 1, "setEnvOs": 1, "getEnvOs": 2, "getEnvOsNonEmpty": 1, "getEnv": 1},
    ),
    "executable-path.cc": (OS, {"PATH_ENV_ROUND_TRIP": 4, "ExecutablePath": 1}),
    "file-content-address.cc": (
        "pynixd reads no method by its bare name: it parses the `fixed:r:` prefixes with `parse_method_algo`",
        {"FileSerialisationMethod": 3, "FileIngestionMethod": 3},
    ),
    "file-descriptor.cc": (
        OS,
        {"ReadLine": 8, "BufferedSourceReadLine": 10, "WriteFull": 1, "CopyFdRangeTest": 5, "openNullFD": 1},
    ),
    "file-system-at.cc": (
        OS,
        {"readLinkAt": 1, "openFileEnsureBeneathNoSymlinks": 1, "openFileEnsureBeneathNoSymlinksDeathTest": 1},
    ),
    "fun.cc": (CONTAINER, {"fun": 19}),
    "hilite.cc": (CLIENT, {"hiliteMatches": 5}),
    "json-utils.cc": (
        "nlohmann JSON helpers; pynixd reads JSON with `json` and pydantic",
        {
            "to_json": 3,
            "from_json": 2,
            "valueAt": 2,
            "getObject": 2,
            "getArray": 2,
            "getString": 2,
            "getIntegralNumber": 2,
            "getBoolean": 2,
            "optionalValueAt": 2,
            "getNullable": 2,
        },
    ),
    "lru-cache.cc": (CONTAINER, {"LRUCache": 13}),
    "memo.cc": (CONTAINER, {"memo": 3}),
    "memory-source-accessor.cc": (
        MEMORY_ACCESSOR,
        {"MemorySourceAccessorTestErrors": 17, "MemorySourceAccessorJsonTest": 2},
    ),
    "monitorfdhup.cc": (OS, {"MonitorFdHup": 1}),
    "nar-listing.cc": (NAR_LISTING, {"NarListingJsonTest": 2, "ShallowNarListingJsonTest": 2}),
    "nix_api_util.cc": (C_API, {"nix_api_util": 2, "nix_api_util_context": 4}),
    "nix_api_util_internal.cc": (C_API, {"nix_api_util_context": 4}),
    "pool.cc": (CONTAINER, {"Pool": 7}),
    "position.cc": (EVALUATOR, {"Position": 4}),
    "processes.cc": (
        OS,
        {"statusOk": 1, "runProgram": 2, "runProgram2": 3, "spawnProgram": 4, "RootSpawnProgram": 1},
    ),
    "ref.cc": (CONTAINER, {"ref": 6}),
    "sort.cc": (
        "C++ sort algorithms; pynixd uses `sorted`",
        {
            "MonotonicSubranges": 2,
            "SortTestPermutations": 2,
            "InsertionSort": 1,
            "RandomPeekSort": 4,
            "SortProperty": 5,
        },
    ),
    "signals.cc": (
        "Nix's process-wide interrupt callbacks; pynixd stops work by the cancellation of its anyio task",
        {"SignalCallbacks": 1},
    ),
    "spawn.cc": (OS, {"SpawnTest": 2}),
    "strings.cc": (
        STRINGS,
        {
            "concatStringsSep": 8,
            "concatMapStringsSep": 4,
            "dropEmptyInitThenConcatStringsSep": 5,
            "tokenizeString": 12,
            "splitStringTest": 13,
            "shellSplitString": 14,
            "optionalBracket": 11,
        },
    ),
    "suggestions.cc": (
        "pynixd prints no 'did you mean' suggestion: no Nix message it copies carries one",
        {"LevenshteinDistanceTest": 1, "Suggestions": 1},
    ),
    "terminal.cc": (
        "`filterANSIEscapes` and `stripANSIEscapes` run only in the nix client's output and in the daemon's own stderr",
        {"filterANSIEscapes": 7, "stripANSIEscapes": 2},
    ),
    "unix/file-descriptor.cc": (OS, {"closeExtraFDs": 2}),
    "unix/file-system-at.cc": (OS, {"fchmodatTryNoFollow": 2}),
    "unix/unix-domain-socket.cc": (OS, {"MessageWithFds": 2, "UnixDomainSocketLongPath": 3}),
    "with-top.cc": (CONTAINER, {"WithTop": 2}),
    "xml-writer.cc": (
        "`XMLWriter` writes the XML of `nix-env --xml` and `nix eval --xml`; pynixd writes only the XML bodies of S3 "
        "and Azure requests",
        {"XMLWriter": 8},
    ),
    "main.cc": ("the main of the tests: no case", {}),
}

FUZZ_FILES = {
    "fuzz/filter-ansi.cc",
    "fuzz/handle-json-message.cc",
    "fuzz/parse-dump.cc",
    "fuzz/parse-dump-case-hacked.cc",
}

DATA_DIRS: dict[str, str] = {
    "memory-source-accessor": MEMORY_ACCESSOR,
    "nar-listing": NAR_LISTING,
}


def covered_sources() -> set[str]:
    found = {port.SOURCE.removeprefix(f"{ROOT}/") for port in PORTS}
    return found | set(WHOLE_FILE) | FUZZ_FILES


def test_every_test_file_has_a_port_or_a_reason() -> None:
    files = {str(p.relative_to(nix_src() / ROOT)) for p in (nix_src() / ROOT).rglob("*.cc")}
    assert files, "the scan found no file"
    assert sorted(files - covered_sources()) == []
    assert sorted(covered_sources() - files) == [], "an entry names no file of the pinned Nix"


@pytest.mark.parametrize("source", sorted(WHOLE_FILE))
def test_a_file_with_no_counterpart_has_the_cases_it_had(source: str) -> None:
    _, fixtures = WHOLE_FILE[source]
    assert Counter(c.fixture for c in gtest_cases(f"{ROOT}/{source}")) == Counter(fixtures)


def test_every_data_file_has_a_reader_or_a_reason() -> None:
    data = unit_test_data(f"{ROOT}/hash.cc")
    found = {str(p.relative_to(data)) for p in data.rglob("*") if p.is_file()}
    assert found, "the scan found no file"
    claimed: set[str] = set()
    for port in PORTS:
        assert not claimed & port.DATA.keys(), f"{port.__name__} claims a file another module claims"
        claimed |= port.DATA.keys()
    unclaimed = {f for f in found - claimed if f.split("/", 1)[0] not in DATA_DIRS}
    assert sorted(unclaimed) == []
    assert sorted(claimed - found) == [], "an entry names no file of the pinned Nix"


def test_the_fuzz_data_has_a_reason() -> None:
    """`fuzz/data` seeds the harnesses (`FUZZ`)."""
    assert sorted(p.name for p in (nix_src() / ROOT / "fuzz" / "data").iterdir()) == [
        "filter-ansi",
        "handle-json-message",
        "nars",
        "nars.dict",
    ]
