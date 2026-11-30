"""`tryResolve` against Nix's golden derivations, `src/libstore-tests/derivation/resolution.cc`.

Each case writes the derivation before, the build trace that names each input's output, and the resolved
derivation after. pynixd resolves the first with the second (`resolve_derivation`) and must give the third.
nixidae/nixidae#1693.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest

from pynixd.goals.resolution import resolve_derivation
from pynixd_store.builder.env import export_requests
from pynixd_store.store_path import StorePath
from tests._conftest.nix_golden import gtest_cases, unit_test_data
from tests._conftest.nix_golden_derivation import basic_derivation, comparable_basic, derivation

if TYPE_CHECKING:
    from collections.abc import Callable

    from nix_daemon_protocol.basic_derivation import BasicDerivation

SOURCE = "libstore-tests/derivation/resolution.cc"

NO_JSON = "pynixd has no codec for Nix's options JSON: it reads the environment"

RESOLVED = ["no-inputs", "with-inputs", "export-ref-subpath", "export-ref-subpath-sa"]
"""The stems whose `-before` resolves to `-after`, or `-resolved` for an export case."""

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {
    **{
        f"try-resolve/{name}.json": None
        for name in (
            "no-inputs-before",
            "no-inputs-buildTrace",
            "no-inputs-after",
            "with-inputs-before",
            "with-inputs-buildTrace",
            "with-inputs-after",
            "resolution-failure-before",
            "resolution-failure-buildTrace",
            "export-ref-subpath-before",
            "export-ref-subpath-buildTrace",
            "export-ref-subpath-resolved",
            "export-ref-subpath-sa-before",
            "export-ref-subpath-sa-buildTrace",
            "export-ref-subpath-sa-resolved",
        )
    },
    **{
        f"try-resolve/{stem}-{state}-options.json": NO_JSON
        for stem in ("export-ref-subpath", "export-ref-subpath-sa")
        for state in ("before", "resolved")
    },
}
"""The files of `data/derivation` this file reads: `None` for a port, else the reason there is none."""

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


# Any: one golden JSON file, of whichever shape its name says.
def golden(name: str) -> Any:
    return json.loads((unit_test_data(SOURCE) / "derivation" / "try-resolve" / f"{name}.json").read_text("utf-8"))


def build_trace(stem: str) -> dict[tuple[StorePath | str, ...], StorePath]:
    """`BuildTrace` (`resolution.cc:37`): each input derivation's output and the path it built."""
    return {(StorePath(key["drvPath"]), key["output"]): StorePath(path) for key, path in golden(f"{stem}-buildTrace")}


def resolve(stem: str) -> BasicDerivation:
    doc = golden(f"{stem}-before")
    drv = derivation(doc)
    return resolve_derivation(drv, drv.compute_store_path(doc["name"]), build_trace(stem))


def test_every_case_is_ported_or_has_a_reason() -> None:
    keys = {c.key for c in gtest_cases(SOURCE)}
    assert keys, "the scan found no case"
    assert sorted(keys - HAND_PORTED - NOT_PORTED.keys()) == []
    assert sorted((HAND_PORTED | NOT_PORTED.keys()) - keys) == [], "an entry names no case of the pinned Nix"


@ports(
    "TryResolveTest.noInputs",
    "TryResolveTest.withInputs",
    "TryResolveTest.exportReferencesGraphPlaceholderSubpath",
    "TryResolveTest.exportReferencesGraphPlaceholderSubpath_structuredAttrs",
)
@pytest.mark.parametrize("stem", RESOLVED)
def test_pynixd_resolves_as_nix_resolves(stem: str) -> None:
    after = golden(f"{stem}-after" if stem in {"no-inputs", "with-inputs"} else f"{stem}-resolved")
    assert comparable_basic(resolve(stem)) == comparable_basic(basic_derivation(after))


@pytest.mark.parametrize("stem", ["export-ref-subpath", "export-ref-subpath-sa"])
def test_an_export_graph_names_the_path_that_holds_the_resolved_subpath(stem: str) -> None:
    """`resolution.cc:329`: the resolved `${dep}/foo` exports `dep`'s output. Before, it names a placeholder,
    which pynixd leaves to the daemon (`export_requests`)."""
    before = derivation(golden(f"{stem}-before"))
    with pytest.raises(ValueError, match="the path '/"):
        export_requests(before.env, "/nix/store")
    out = StorePath("f1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-dep-out")
    assert export_requests(resolve(stem).env, "/nix/store") == {"refs": [out]}


@ports("TryResolveTest.resolutionFailure")
def test_an_input_with_no_built_output_does_not_resolve() -> None:
    """Nix answers `nullopt` (`resolution.cc:272`); pynixd raises."""
    assert build_trace("resolution-failure") == {}
    with pytest.raises(ValueError, match="No resolved path for"):
        resolve("resolution-failure")
