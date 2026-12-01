"""The Fibonacci chain of `src/libstore-tests/outputs-query.cc` (nixidae/nixidae#1693, NixOS/nix#15713).

In the pinned Nix a floating output's realisation is keyed by derivation path, and resolving a chain asked for
each realisation once per route to it: Fib(N) queries. pynixd keys realisations by 2.x's derivation hash
(`output_hashes`), so the same chain costs one walk of `hashDerivationModulo` over the closure. The regression's
counterpart is how often that walk reads each derivation: once, for N derivations.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pynixd_store.drv_hash import hashes_memo, output_hashes
from tests._conftest.nix_golden import unaccounted
from tests._conftest.nix_golden_derivation import derivation

if TYPE_CHECKING:
    from pynixd_store.drv_parser import Derivation

SOURCE = "libstore-tests/outputs-query.cc"

PORTED = {"OutputsQueryTest.fibonacciChainQueryCount"}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

N = 10


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def leaf(name: str, inputs: list[str]) -> Derivation:
    """`makeLeafDrv`: one floating NAR-hashed output, built by `/bin/sh`."""
    return derivation(
        {
            "version": 4,
            "name": name,
            "outputs": {"out": {"method": "nar", "hashAlgo": "sha256"}},
            "inputs": {"srcs": [], "drvs": {base: {"outputs": ["out"], "dynamicOutputs": {}} for base in inputs}},
            "system": "x86_64-linux",
            "builder": "/bin/sh",
            "args": [],
            "env": {},
        }
    )


async def test_a_fibonacci_chain_reads_each_derivation_once() -> None:
    drvs: dict[str, Derivation] = {}
    paths: list[str] = []
    for i in range(N + 1):
        drv = leaf(f"d{i}", paths[-2:] if i >= 2 else [])
        path = str(drv.compute_store_path(f"d{i}"))
        drvs[path] = drv
        paths.append(path.rsplit("/", 1)[1])
    reads: list[str] = []

    async def read(drv_path: str) -> Derivation | None:
        reads.append(drv_path)
        return drvs.get(drv_path) or drvs.get(f"/nix/store/{drv_path}")

    top = drvs[f"/nix/store/{paths[-1]}"]
    assert await output_hashes(top, read, cache=hashes_memo()) is not None
    assert len(reads) == N
    assert len(set(reads)) == N
