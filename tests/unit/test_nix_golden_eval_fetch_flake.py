"""Every file of `src/libexpr-tests`, `src/libfetchers-tests` and `src/libflake-tests` has a reason (nixidae/nixidae#1693).

pynixd has no evaluator, no fetcher and no flake: a client evaluates, fetches and locks, and pynixd stores and builds
what it sends. So no file of these three suites has a port. `WHOLE_FILE` holds each file's reason and the number of
cases of each fixture, so a case Nix adds or removes fails this test, and a file Nix adds fails it too.
"""

from __future__ import annotations

from collections import Counter

import pytest

from tests._conftest.nix_golden import gtest_cases, nix_src

EVALUATOR = "the evaluator; pynixd evaluates nothing: a client evaluates and sends pynixd the derivations"
FETCHERS = "the fetchers; pynixd fetches no source: a client or a builder fetches, and pynixd stores the result"
FLAKES = "flakes; pynixd evaluates no flake and locks no input"
C_API = "the C API, which pynixd does not bind"
BENCHMARK = "a benchmark of the evaluator: it asserts nothing"
MAIN = "the main of the tests: no case"

WHOLE_FILE: dict[str, dict[str, tuple[str, dict[str, int]]]] = {
    "libexpr-tests": {
        "bench-main.cc": (MAIN, {}),
        "derived-path.cc": (
            "a derived path round trip through an evaluator value; pynixd's own derived paths are the libstore ports",
            {"DerivedPathExpressionTest": 4},
        ),
        "dynamic-attrs-bench.cc": (BENCHMARK, {"BENCHMARK": 1}),
        "error_traces.cc": (EVALUATOR, {"ErrorTraceTest": 2}),
        "eval.cc": (
            "the evaluator and its `allowed-uris` check; pynixd only renders `allowed-uris` into `nix.conf`",
            {"nix_isAllowedURI": 9, "EvalStateTest": 5, "PureEvalTest": 1, "LibExprTest": 3},
        ),
        "get-drvs-bench.cc": (BENCHMARK, {"BENCHMARK": 1}),
        "json.cc": (EVALUATOR, {"JSONValueTest": 9}),
        "lazy-fetcher-attr.cc": (EVALUATOR, {"LazyFetcherAttrTest": 3}),
        "main.cc": (MAIN, {}),
        "nix_api_eval.cc": (C_API, {"nix_api_expr_test": 15}),
        "nix_api_expr.cc": (C_API, {"nix_api_expr_test": 21, "nix_api_gc_test": 1}),
        "nix_api_external.cc": (C_API, {"nix_api_expr_test": 5}),
        "nix_api_value.cc": (C_API, {"nix_api_expr_test": 26}),
        "nix_api_value_internal.cc": (C_API, {}),
        "primops.cc": (
            EVALUATOR,
            {"PrimOpTest": 107, "ToStringPrimOpTest": 1, "CompareVersionsPrimOpTest": 1, "ParseDrvNamePrimOpTest": 1},
        ),
        "recursion-stack-use.cc": (EVALUATOR, {"RecursionStackUseTest": 1}),
        "regex-cache-bench.cc": (BENCHMARK, {"BENCHMARK": 1}),
        "search-path.cc": (EVALUATOR, {"LookupPathElem": 13}),
        "trivial.cc": (EVALUATOR, {"TrivialExpressionTest": 40, "AttrSetMergeTrvialExpressionTest": 1, "X1": 2}),
        "value/context.cc": (
            "a string context of the evaluator; no context reaches the daemon protocol",
            {"NixStringContextElemTest": 11},
        ),
        "value/print.cc": (EVALUATOR, {"ValuePrintingTests": 42, "StringPrintingTests": 1}),
        "value/value.cc": (EVALUATOR, {"ValueTest": 3}),
    },
    "libfetchers-tests": {
        "access-tokens.cc": (
            "the fetchers' `access-tokens` lookup; pynixd only renders `access-tokens` into `nix.conf`",
            {"AccessKeysTest": 6},
        ),
        "attrs.cc": (FETCHERS, {"LazyAttr": 8, "Attr": 1}),
        "git-lfs-fetch.cc": (FETCHERS, {"GitLFSParameterizedTestFixture": 1}),
        "git-utils.cc": (FETCHERS, {"GitUtilsTest": 4, "GitUtils": 1}),
        "git.cc": (FETCHERS, {"GitTest": 2}),
        "input.cc": (FETCHERS, {"InputFromAttrsTest": 1, "GitHubInputTest": 1, "GitInputTest": 1}),
        "merkle-tar-adapter.cc": (
            "the fetchers unpack a tarball into a Git tree; pynixd unpacks no tarball",
            {"MerkleTarAdapterTest": 46},
        ),
        "nix_api_fetchers.cc": (C_API, {"nix_api_store_test": 1}),
        "public-key.cc": (
            "the SSH key that verifies a Git commit's signature in the fetchers",
            {"PublicKeyTest": 3},
        ),
        "registry.cc": ("the flake registries, which the client reads", {"Registry": 4}),
    },
    "libflake-tests": {
        "flakeref.cc": (FLAKES, {"parseFlakeRef": 4, "InputFromURLTest": 1, "to_string": 1}),
        "nix_api_flake.cc": (C_API, {"nix_api_store_test": 5}),
        "url-name.cc": (FLAKES, {"getNameFromURL": 1}),
    },
}

DATA: dict[str, dict[str, str]] = {
    "libexpr-tests": {".gitkeep": "keeps the empty directory"},
    "libfetchers-tests": {
        "public-key/defaultType.json": FETCHERS,
        "public-key/noRoundTrip.json": FETCHERS,
        "public-key/simple.json": FETCHERS,
    },
    "libflake-tests": {".gitkeep": "keeps the empty directory"},
}

CASES = [(root, source) for root, files in WHOLE_FILE.items() for source in sorted(files)]

SUITES: dict[str, str] = {
    "libexpr-tests": "this module",
    "libfetchers-tests": "this module",
    "libflake-tests": "this module",
    "libstore-tests": "`test_nix_golden_libstore.py`",
    "libutil-tests": "`test_nix_golden_libutil.py`",
    "nix-functional-tests": "the functional suite, not a unit suite: nixidae/nixidae#1248",
}


def test_every_unit_suite_of_nix_has_a_ledger() -> None:
    assert sorted(p.name for p in nix_src().glob("*-tests")) == sorted(SUITES)


@pytest.mark.parametrize("root", sorted(WHOLE_FILE))
def test_every_test_file_has_a_reason(root: str) -> None:
    files = {str(p.relative_to(nix_src() / root)) for p in (nix_src() / root).rglob("*.cc")}
    assert files, "the scan found no file"
    assert sorted(files - WHOLE_FILE[root].keys()) == []
    assert sorted(WHOLE_FILE[root].keys() - files) == [], "an entry names no file of the pinned Nix"


@pytest.mark.parametrize(("root", "source"), CASES, ids=[f"{r}/{s}" for r, s in CASES])
def test_a_file_has_the_cases_it_had(root: str, source: str) -> None:
    _, fixtures = WHOLE_FILE[root][source]
    assert Counter(c.fixture for c in gtest_cases(f"{root}/{source}")) == Counter(fixtures)


@pytest.mark.parametrize("root", sorted(DATA))
def test_every_data_file_has_a_reason(root: str) -> None:
    data = nix_src() / root / "data"
    assert sorted(str(p.relative_to(data)) for p in data.rglob("*") if p.is_file()) == sorted(DATA[root])
