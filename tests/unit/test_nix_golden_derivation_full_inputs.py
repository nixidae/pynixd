"""Deep dynamic inputs, `src/libstore-tests/derivation/full-inputs.cc`.

Nix builds `root.drv^a^b^c` into its input map with `FullInputs::fromSet` and asserts the orientation: the
innermost output name sits nearest the root, `map[root].childMap["a"].childMap["b"].value = {"c"}`. pynixd
builds no input map from derived paths: it reads the map from the ATerm. So the port writes that map and
parses it back, at the same depth. nixidae/nixidae#1693.
"""

from __future__ import annotations

from pynixd_store.drv_parser import ChildMapNode, Derivation, parse_drv
from pynixd_store.store_path import DrvOutput, StorePath
from tests._conftest.nix_golden import gtest_cases
from tests._conftest.nix_golden_derivation import comparable

SOURCE = "libstore-tests/derivation/full-inputs.cc"

ROOT = StorePath("c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-root.drv")
SRC = StorePath("c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-src")

DATA: dict[str, str | None] = {}


def test_every_case_is_ported() -> None:
    assert {c.key for c in gtest_cases(SOURCE)} == {"FullInputs.fromSetRoundTripsDeeplyDynamicInputs"}


def test_a_depth_three_input_round_trips_in_nix_orientation() -> None:
    node = ChildMapNode(children={"a": ChildMapNode(children={"b": ChildMapNode(outputs=["c"])})})
    drv = Derivation(
        outputs=[DrvOutput(hash_algo="r:sha256", hash_value="", output_name="out", path="")],
        input_srcs={SRC},
        platform="x86_64-linux",
        builder="/bin/sh",
        is_dynamic=True,
        dynamic_input_drvs={ROOT: node},
    )
    text = drv.serialize()
    assert f'[("{ROOT}",([],[("a",([],[("b",["c"])]))]))]' in text
    assert comparable(parse_drv(text, name="root")) == comparable(drv)
