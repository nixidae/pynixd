"""The input address against Nix's golden derivations, `src/libstore-tests/derivation/masked.cc`.

Two fixed-output sources differ in their builder only. Each feeds an input-addressed intermediate, and two
parents take the intermediates' outputs: one from both, one from one. Masked, the sources are one, so the
intermediates are one and so are the parents. Nix writes each derivation, and each fully masked text it hashes,
as a golden file. nixidae/nixidae#1693.
"""

from __future__ import annotations

import dataclasses
import hashlib
from typing import TYPE_CHECKING

import pytest

from pynixd_store.drv_hash import hashes_memo, input_hashes, make_output_path, output_hashes
from pynixd_store.drv_parser import Derivation, parse_drv
from pynixd_store.store_path import DrvOutput, StorePath
from tests._conftest.nix_golden import gtest_cases, unit_test_data
from tests._conftest.nix_golden_derivation import comparable, load

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/derivation/masked.cc"

STEMS = ["source-first", "source-second", "intermediate-first", "intermediate-second", "parent-split", "parent-joined"]
"""`MaskedHashTest::stems` (`masked.cc:56`)."""

MASKED = ["intermediate-first", "intermediate-second", "parent-split", "parent-joined"]
"""The stems of `MaskedHashFullyMasked` (`masked.cc:327`): a fixed output has no single masked text."""

INPUT_MASKED = ["intermediate-first", "intermediate-second"]
"""The stems of `MaskedHashInputMasked` (`masked.cc:408`): input-addressed, with input derivations to mask."""

NO_JSON = "pynixd has no codec for Nix's derivation JSON: the JSON is the expected value of the ATerm cases here"
NO_MASKED_READER = (
    "pynixd only writes a masked derivation, to hash it (`hash_derivation_modulo`), and never reads one back: "
    "`parse_drv` takes an input derivation's store path, not its hash"
)

NOT_PORTED: dict[str, str] = {
    "MaskedHashJsonTest.from_json": NO_JSON,
    "MaskedHashJsonTest.to_json": NO_JSON,
    "MaskedHashFullyMaskedJsonTest.from_json": NO_JSON,
    "MaskedHashFullyMaskedJsonTest.to_json": NO_JSON,
    "MaskedHashInputMaskedTest.from_json": NO_JSON,
    "MaskedHashInputMaskedTest.to_json": NO_JSON,
    "MaskedHashTest.inputDrvWithoutOutputsRejectedInJson": NO_JSON,
    "MaskedHashFullyMaskedTest.from_aterm": NO_MASKED_READER,
    "MaskedHashInputMaskedTest.from_aterm": NO_MASKED_READER,
    "MaskedHashTest.nonCanonicalInputDrvHashRejected": NO_MASKED_READER,
}

DATA: dict[str, str | None] = {
    **{f"masked/{stem}{suffix}": None for stem in STEMS for suffix in (".drv", ".json")},
    **{f"masked/{stem}-fully-masked.drv": None for stem in MASKED},
    **{f"masked/{stem}-fully-masked.json": NO_JSON for stem in MASKED},
    **{f"masked/{stem}-input-masked.drv": None for stem in INPUT_MASKED},
    **{f"masked/{stem}-input-masked.json": NO_JSON for stem in INPUT_MASKED},
}
"""The files of `data/derivation` this file reads: `None` for a port, else the reason there is none."""

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def data(name: str) -> str:
    return (unit_test_data(SOURCE) / "derivation" / "masked" / name).read_text(encoding="utf-8")


def named(stem: str) -> Derivation:
    return load(unit_test_data(SOURCE) / "derivation" / "masked" / f"{stem}.json")


def name_of(stem: str) -> str:
    return stem.split("-", 1)[0]


class Written:
    """The derivations a test has handed out paths to: `MaskedHashTest::Written` (`masked.cc:87`)."""

    def __init__(self) -> None:
        self.by_path: dict[str, Derivation] = {}

    def ref(self, drv: Derivation, name: str) -> StorePath:
        path = drv.compute_store_path(name)
        self.by_path[str(path)] = drv
        return path

    async def read(self, path: str) -> Derivation | None:
        return self.by_path.get(path)


def every_golden() -> Written:
    written = Written()
    for stem in STEMS:
        written.ref(named(stem), name_of(stem))
    return written


async def masked(written: Written, drv: Derivation) -> str:
    """`fullyMaskDerivation` (`masked.cc:190`), unparsed: the text whose hash is the input address."""
    found = await input_hashes(drv, written.read, hashes_memo())
    assert found is not None, "an input derivation is missing"
    inputs = found.value
    return drv.unparse(maskOutputs=True, actualInputs={digest: (outs, {}) for digest, outs in inputs.items()})


async def filled_in(written: Written, drv: Derivation, name: str) -> Derivation:
    """`fillInOutputPaths` of a deferred derivation: each output's path from the masked hash."""
    digest = hashlib.sha256((await masked(written, drv)).encode()).digest()
    paths = {o.output_name: make_output_path(o.output_name, digest, name) for o in drv.outputs}
    return dataclasses.replace(
        drv,
        outputs=[DrvOutput(hash_algo="", hash_value="", output_name=k, path=v) for k, v in paths.items()],
        env={**drv.env, **paths},
    )


def parent(inputs: dict[StorePath, list[str]]) -> Derivation:
    """`makeParent` (`masked.cc:154`)."""
    return Derivation(
        outputs=[DrvOutput(hash_algo="", hash_value="", output_name="out", path="")],
        input_drvs=inputs,
        platform="x86_64-linux",
        builder="/bin/parent",
    )


def test_every_case_is_ported_or_has_a_reason() -> None:
    keys = {c.key for c in gtest_cases(SOURCE)}
    assert keys, "the scan found no case"
    assert sorted(keys - HAND_PORTED - NOT_PORTED.keys()) == []
    assert sorted((HAND_PORTED | NOT_PORTED.keys()) - keys) == [], "an entry names no case of the pinned Nix"
    assert sorted(HAND_PORTED & NOT_PORTED.keys()) == [], "a case is both ported and not"


@ports("MaskedHashATermTest.from_aterm")
@pytest.mark.parametrize("stem", STEMS)
def test_pynixd_reads_the_aterm_of_nix(stem: str) -> None:
    assert comparable(parse_drv(data(f"{stem}.drv"), name=name_of(stem))) == comparable(named(stem))


@ports("MaskedHashATermTest.to_aterm")
@pytest.mark.parametrize("stem", STEMS)
def test_pynixd_writes_the_aterm_of_nix(stem: str) -> None:
    assert named(stem).serialize() == data(f"{stem}.drv")


def test_each_input_is_the_path_nix_computed() -> None:
    """`drvRef` (`masked.cc:174`): each golden derivation names its inputs by the path `computeStorePath` gives."""
    paths = {stem: str(named(stem).compute_store_path(name_of(stem))) for stem in STEMS}
    inputs = {stem: sorted(map(str, named(stem).input_drvs)) for stem in STEMS}
    assert inputs["intermediate-first"] == [paths["source-first"]]
    assert inputs["intermediate-second"] == [paths["source-second"]]
    assert inputs["parent-split"] == sorted([paths["intermediate-first"], paths["intermediate-second"]])
    assert inputs["parent-joined"] == [paths["intermediate-second"]]


@ports("MaskedHashFullyMaskedTest.to_aterm")
@pytest.mark.parametrize("stem", MASKED)
async def test_pynixd_masks_as_nix_masks(stem: str) -> None:
    assert await masked(every_golden(), named(stem)) == data(f"{stem}-fully-masked.drv")


@ports("MaskedHashInputMaskedTest.to_aterm")
@pytest.mark.parametrize("stem", INPUT_MASKED)
async def test_pynixd_masks_the_inputs_as_nix_masks_them(stem: str) -> None:
    """`inputMaskDerivation` (`masked.cc:200`): the input derivations masked, the outputs kept. Its hash is what a
    dependent takes as this derivation's hash (`_compute_closure_hashes`)."""
    drv = named(stem)
    found = await input_hashes(drv, every_golden().read, hashes_memo())
    assert found is not None, "an input derivation is missing"
    inputs = found.value
    text = drv.unparse(maskOutputs=False, actualInputs={digest: (outs, {}) for digest, outs in inputs.items()})
    assert text == data(f"{stem}-input-masked.drv")
    digest = hashlib.sha256(text.encode()).hexdigest()
    assert drv.hash_derivation_modulo(mask_outputs=False, input_drv_hashes=inputs) == dict.fromkeys(
        ("dev", "out"), digest
    )


@pytest.mark.parametrize("stem", ["intermediate-first", "intermediate-second"])
async def test_the_masked_hash_gives_the_output_paths_nix_wrote(stem: str) -> None:
    """`fillInOutputPaths` (`masked.cc:144`) wrote the paths of the golden intermediates from this hash.

    `makeIntermediate` names no output variable: fill-in hashes the text with none, then adds them
    (`derivations.cc:410`).
    """
    written = every_golden()
    deferred = named(stem)
    deferred = dataclasses.replace(
        deferred,
        outputs=[DrvOutput(hash_algo="", hash_value="", output_name=o.output_name, path="") for o in deferred.outputs],
        env={},
    )
    filled = await filled_in(written, deferred, "intermediate")
    assert comparable(filled) == comparable(named(stem))


@ports("MaskedHashTest.collidingInputDrvsMergeOutputNames")
async def test_colliding_input_drvs_merge_their_output_names() -> None:
    written = every_golden()
    first, second = named("intermediate-first"), named("intermediate-second")
    assert comparable(first)["outputs"] == comparable(second)["outputs"]
    assert first.compute_store_path("intermediate") != second.compute_store_path("intermediate")
    assert await masked(written, first) == await masked(written, second)
    joined = await masked(written, named("parent-joined"))
    assert await masked(written, named("parent-split")) == joined
    split_other = parent({written.ref(first, "intermediate"): ["dev"], written.ref(second, "intermediate"): ["out"]})
    assert await masked(written, split_other) == joined


@ports("MaskedHashTest.differingOutputNamesDiffer")
async def test_the_output_names_asked_for_are_part_of_the_hash() -> None:
    written = every_golden()
    intermediate = written.ref(named("intermediate-first"), "intermediate")
    just_out = parent({intermediate: ["out"]})
    both = parent({intermediate: ["dev", "out"]})
    assert await masked(written, just_out) != await masked(written, both)


@ports("MaskedHashTest.fixedOutputIsProvenanceFree")
async def test_a_fixed_output_hash_ignores_how_it_is_made() -> None:
    written = every_golden()
    first = await output_hashes(named("source-first"), written.read, hashes_memo())
    second = await output_hashes(named("source-second"), written.read, hashes_memo())
    assert first is not None
    assert len(first) == 1
    assert first == second


@ports("MaskedHashTest.differingInputDrvsDiffer")
async def test_an_input_that_differs_unmasked_changes_the_hash() -> None:
    written = every_golden()
    source = written.ref(named("source-first"), "source")

    async def intermediate(builder: str) -> StorePath:
        deferred = Derivation(
            outputs=[DrvOutput(hash_algo="", hash_value="", output_name=o, path="") for o in ("dev", "out")],
            input_drvs={source: ["out"]},
            platform="x86_64-linux",
            builder=builder,
        )
        return written.ref(await filled_in(written, deferred, "intermediate"), "intermediate")

    a = parent({await intermediate("/bin/intermediate"): ["out"]})
    b = parent({await intermediate("/bin/something-else"): ["out"]})
    assert await masked(written, a) != await masked(written, b)
