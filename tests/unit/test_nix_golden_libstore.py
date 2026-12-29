"""Every file of `src/libstore-tests` has a port or a reason, and so does every file of its data (nixidae/nixidae#1693).

A port module names its file in `SOURCE` (or several in `SOURCES`) and its data files in `DATA`. A file with no
counterpart in pynixd at all is in `WHOLE_FILE` here, with its reason and its cases, so a case Nix adds there fails
this test.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from tests._conftest.nix_golden import cases, gtest_cases, nix_src, unit_test_data
from tests.unit import (
    test_nix_golden_buildenv as buildenv,
    test_nix_golden_common_protocol as common_protocol,
    test_nix_golden_content_address as content_address,
    test_nix_golden_derivation_data as derivation_data,
    test_nix_golden_derived_path as derived_path,
    test_nix_golden_downstream_placeholder as downstream_placeholder,
    test_nix_golden_filetransfer_request as filetransfer_request,
    test_nix_golden_filetransfer_retry as filetransfer_retry,
    test_nix_golden_machines as machines,
    test_nix_golden_named_key as named_key,
    test_nix_golden_outputs_query as outputs_query,
    test_nix_golden_outputs_spec as outputs_spec,
    test_nix_golden_path as path,
    test_nix_golden_path_info as path_info,
    test_nix_golden_pathlocks as pathlocks,
    test_nix_golden_realisation as realisation,
    test_nix_golden_references as references,
    test_nix_golden_s3_url as s3_url,
    test_nix_golden_serve_protocol as serve_protocol,
    test_nix_golden_store_config as store_config,
    test_nix_golden_store_reference as store_reference,
    test_nix_golden_worker_protocol as worker_protocol,
)

if TYPE_CHECKING:
    from types import ModuleType

ROOT = "libstore-tests"

PORTS: list[ModuleType] = [
    buildenv,
    content_address,
    derived_path,
    downstream_placeholder,
    filetransfer_request,
    filetransfer_retry,
    machines,
    named_key,
    outputs_query,
    outputs_spec,
    path,
    pathlocks,
    realisation,
    references,
    s3_url,
    store_reference,
]
"""Modules with one `SOURCE` and a `DATA` of their own."""

PROTOCOLS: list[ModuleType] = [common_protocol, serve_protocol, worker_protocol]
"""The characterization ports: each reads the golden files its cases name (`cases()`)."""

C_API = "the C API, which pynixd does not bind"
SUBSTITUTION = (
    "snapshots of dummy stores around one substitution goal; pynixd has no dummy store, and its substitution "
    "runs against real caches in `tests/functional`"
)
NO_DISK_CACHE = (
    "pynixd keeps narinfo answers in in-memory TTL caches (`substitution_queue.py`), not in Nix's SQLite cache"
)
BENCH = "a Google Benchmark, which measures and asserts nothing"
FUZZ = "a libFuzzer harness that asserts nothing beyond not crashing; pynixd's parsers run under hypothesis instead"

WHOLE_FILE: dict[str, tuple[str, frozenset[str]]] = {
    "nar-info-disk-cache.cc": (NO_DISK_CACHE, frozenset({"NarInfoDiskCacheImpl.create_and_read"})),
    "worker-substitution.cc": (
        SUBSTITUTION,
        frozenset(
            f"WorkerSubstitutionTest.{n}"
            for n in (
                "singleStoreObject",
                "singleRootStoreObjectWithSingleDepStoreObject",
                "floatingDerivationOutput",
                "floatingDerivationOutputWithDepDrv",
            )
        ),
    ),
    "daemon.cc": (
        "Nix's process-wide interrupt flag (`setInterrupted`), which an interrupted handshake must clear; pynixd "
        "has no such flag: a stopped connection is the cancellation of its anyio task",
        frozenset({"DaemonConnection.interruptedHandshakeClearsInterrupt"}),
    ),
    "filetransfer.cc": (
        "curl's queue of transfers that wait for one HTTP/1.1 connection; pynixd's HTTP client is aiohttp, and a "
        "transfer that waits for a connection there has no connect timeout running",
        frozenset({"FileTransferTest.http1QueueSizeEqualToNumberOfConnections"}),
    ),
    "path-bench.cc": (
        BENCH,
        frozenset(
            f"BM_MaybeParseStorePath.{n}"
            for n in ("ValidCanonical", "SubpathNixFile", "OutsideStore", "InvalidBasename")
        ),
    ),
    "ref-scan-bench.cc": (BENCH, frozenset({"BENCHMARK.BM_RefScanSinkRandom"})),
    "register-valid-paths-bench.cc": (BENCH, frozenset({"BENCHMARK.BM_RegisterValidPathsDerivations"})),
    "bench-main.cc": ("the main of the benchmarks: no case", frozenset()),
    "main.cc": ("the main of the tests: no case", frozenset()),
}

C_API_FIXTURES = {
    "NixApiStoreTestWithRealisedPath": 6,
    "nix_api_store_test": 15,
    "nix_api_store_test_base": 4,
    "nix_api_util_context": 6,
}
"""`nix_api_store.cc`: the cases of each fixture. Every one calls the C API (`C_API`)."""

FUZZ_FILES = {"fuzz/parse-derivation.cc", "fuzz/parse-derivation-experimental.cc", "fuzz/store-path.cc"}

HANDSHAKES = {f"{protocol}/handshake-to-client.bin" for protocol in ("serve-protocol", "worker-protocol")}
"""Read by the handshake `TEST_F` cases of the two protocol ports, which name no stem."""

STALE = {
    f"{protocol}/{stem}{suffix}"
    for protocol in ("common-protocol", "serve-protocol", "worker-protocol")
    for stem in ("drv-output", "realisation", "realisation-with-deps")
    for suffix in (".bin", ".json")
}
"""Golden files no case of the pinned Nix reads: the cases that wrote them are gone from its protocol tests."""

DATA_DIRS: dict[str, str] = {
    "derivation": "test_nix_golden_derivation_data.py claims each file",
    "worker-substitution": SUBSTITUTION,
    "dummy-store": "test_nix_golden_store_config.py claims each file",
}


def covered_sources() -> set[str]:
    found = {port.SOURCE.removeprefix(f"{ROOT}/") for port in [*PORTS, *PROTOCOLS]}
    found |= {s.removeprefix(f"{ROOT}/") for s in (*path_info.SOURCES, *store_config.NOT_PORTED)}
    found |= {port.SOURCE.removeprefix(f"{ROOT}/") for port in derivation_data.PORTS}
    return found | set(WHOLE_FILE) | {"nix_api_store.cc"} | FUZZ_FILES


def test_every_test_file_has_a_port_or_a_reason() -> None:
    files = {str(p.relative_to(nix_src() / ROOT)) for p in (nix_src() / ROOT).rglob("*.cc")}
    assert files, "the scan found no file"
    assert sorted(files - covered_sources()) == []
    assert sorted(covered_sources() - files) == [], "an entry names no file of the pinned Nix"


@pytest.mark.parametrize("source", sorted(WHOLE_FILE))
def test_a_file_with_no_counterpart_has_the_cases_it_had(source: str) -> None:
    _, keys = WHOLE_FILE[source]
    assert {c.key for c in gtest_cases(f"{ROOT}/{source}")} == keys


def test_the_c_api_file_has_the_cases_it_had() -> None:
    found: dict[str, int] = {}
    for case in gtest_cases(f"{ROOT}/nix_api_store.cc"):
        found[case.fixture] = found.get(case.fixture, 0) + 1
    assert found == C_API_FIXTURES


def protocol_files(port: ModuleType) -> set[str]:
    directory = port.SOURCE.rsplit("/", 1)[1].removesuffix(".cc")
    root = unit_test_data(port.SOURCE) / directory
    return {
        f"{directory}/{case.stem}{suffix}"
        for case in cases(port.SOURCE)
        for suffix in (".bin", ".json")
        if (root / f"{case.stem}{suffix}").is_file()
    }


def test_every_data_file_has_a_reader_or_a_reason() -> None:
    data = unit_test_data(f"{ROOT}/path.cc")
    found = {str(p.relative_to(data)) for p in data.rglob("*") if p.is_file()}
    assert found, "the scan found no file"
    claimed: set[str] = set()
    for port in PORTS:
        assert not claimed & port.DATA.keys(), f"{port.__name__} claims a file another module claims"
        claimed |= port.DATA.keys()
    claimed |= path_info.data_files().keys() | store_config.DATA.keys()
    for port in PROTOCOLS:
        claimed |= protocol_files(port)
    claimed |= HANDSHAKES | STALE
    unclaimed = {f for f in found - claimed if f.split("/", 1)[0] not in DATA_DIRS}
    assert sorted(unclaimed) == []
    assert sorted(claimed - found) == [], "an entry names no file of the pinned Nix"


def test_the_fuzz_data_has_a_reason() -> None:
    """`fuzz/data` seeds the harnesses (`FUZZ`)."""
    assert sorted(p.name for p in (nix_src() / ROOT / "fuzz" / "data").iterdir()) == [
        "derivations",
        "derivations.dict",
        "store-paths",
    ]
