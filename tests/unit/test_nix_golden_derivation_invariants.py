"""`checkInvariants` against Nix's golden derivations, `src/libstore-tests/derivation/invariants.cc`.

Nix's cases call `fillInOutputPaths`, which writes an input-addressed output's path into a derivation. pynixd
writes no derivation: it checks one it registers (`register.derivation_outputs`), as `checkInvariants`. So a
fill-in case is ported as its two states: the check names the filled-in path as what the deferred output
should be, and it takes the filled-in derivation as it is. nixidae/nixidae#1693.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store.content_address import ContentAddress, Method, content_addressed_path
from pynixd_store.drv_parser import Derivation
from pynixd_store.register import DrvReader, RegistrationError, derivation_outputs, on_disk, with_added
from pynixd_store.store_layout import StoreLayout
from pynixd_store.store_path import DrvOutput
from tests._conftest.nix_golden import gtest_cases, unit_test_data
from tests._conftest.nix_golden_derivation import load

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/derivation/invariants.cc"

ANSI = re.compile(r"\x1b\[[0-9;]*m")
FEATURES = frozenset({"ca-derivations", "dynamic-derivations", "impure-derivations"})
RPC = "builder-rpc-v0"
WRONG = "/nix/store/c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-wrong-name"

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {
    **{
        f"invariants/{stem}.json": None
        for stem in (
            "filled-in-deferred-empty-env-var-pre",
            "filled-in-deferred-empty-env-var-post",
            "filled-in-deferred-no-env-var-pre",
            "filled-in-deferred-no-env-var-post",
            "filled-in-idempotent",
            "bad-path",
            "depends-on-drv-pre",
            "bad-depends-on-drv-pre",
        )
    },
    "invariants/bad-env-var.json": "no case of the pinned Nix reads or writes it: `warnsOnIncorrectEnvVarForDeferred` "
    "builds its derivation in C++",
}
"""The files of `data/derivation` this file reads: `None` for a port, else the reason there is none."""

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def golden(stem: str) -> Derivation:
    return load(unit_test_data(SOURCE) / "derivation" / "invariants" / f"{stem}.json")


class Store:
    """A store directory of `.drv` files, which `derivation_outputs` reads as Nix's dummy store does."""

    def __init__(self, root: Path) -> None:
        self.layout = StoreLayout(
            store_dir=Path("/nix/store"),
            real_store_dir=root,
            state_dir=root / "state",
            log_dir=root / "log",
            relocated=False,
        )

    async def write(self, drv: Derivation, name: str) -> str:
        path = drv.compute_store_path(name)
        await anyio.Path(self.layout.real_store_dir / path.name).write_text(drv.serialize(), encoding="utf-8")
        return str(path)

    async def check(self, drv: Derivation, name: str) -> tuple[dict[str, str], list[str]]:
        """The outputs and warnings of *drv*, checked from its bytes before its file exists, then from the file.

        Both must agree: a store with no files on disk registers from the NAR's bytes (nixidae/nixidae#1843).
        """
        path = str(drv.compute_store_path(name))
        read = on_disk(self.layout)
        from_bytes = await self._outputs(path, with_added({path: drv.serialize().encode()}, "/nix/store", read))
        await self.write(drv, name)
        from_file = await self._outputs(path, read)
        assert from_bytes == from_file
        if isinstance(from_file, str):
            raise RegistrationError(from_file)
        return from_file

    @staticmethod
    async def _outputs(path: str, read: DrvReader) -> tuple[dict[str, str], list[str]] | str:
        """The outputs and warnings, or the refusal's words."""
        warnings: list[str] = []
        try:
            outputs = await derivation_outputs(path, "/nix/store", FEATURES, warnings, read)
        except RegistrationError as error:
            return str(error)
        return outputs, [ANSI.sub("", w) for w in warnings]

    async def refusal(self, drv: Derivation, name: str) -> str:
        with pytest.raises(RegistrationError) as refused:
            await self.check(drv, name)
        return ANSI.sub("", str(refused.value))


def dependency() -> Derivation:
    """`makeCAFloatingDependency` (`invariants.cc:30`)."""
    return Derivation(
        outputs=[DrvOutput(hash_algo="r:sha256", hash_value="", output_name="out", path="")],
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"out": ""},
    )


def test_every_case_is_ported_or_has_a_reason() -> None:
    keys = {c.key for c in gtest_cases(SOURCE)}
    assert keys, "the scan found no case"
    assert sorted(keys - HAND_PORTED - NOT_PORTED.keys()) == []
    assert sorted((HAND_PORTED | NOT_PORTED.keys()) - keys) == [], "an entry names no case of the pinned Nix"


FILL_IN = {
    "FillInOutputPathsTest.fillsDeferredOutputs_emptyStringEnvVar": "filled-in-deferred-empty-env-var",
    "FillInOutputPathsTest.fillsDeferredOutputs_empty_string_var": "filled-in-deferred-no-env-var",
}


@ports(*FILL_IN)
@pytest.mark.parametrize("stem", FILL_IN.values())
async def test_the_path_a_deferred_output_should_have_is_the_one_nix_fills_in(tmp_path: Path, stem: str) -> None:
    store = Store(tmp_path)
    path = golden(f"{stem}-post").outputs[0].path
    _, warnings = await store.check(golden(f"{stem}-pre"), stem)
    assert warnings == [
        f"warning: derivation has incorrect deferred output, should be '{path}'.\n"
        "This will be an error in future versions of Nix; compatibility of CA derivations will be broken."
    ]


async def test_a_filled_in_derivation_whose_variable_was_empty_passes(tmp_path: Path) -> None:
    """Masking blanks a variable that names an output (`masked.cc:221`), so the hash ignores what fill-in wrote.

    A variable fill-in added is not blanked but kept, so `filled-in-deferred-no-env-var-post` hashes to another
    path: Nix does not check it, and neither does this port.
    """
    post = golden("filled-in-deferred-empty-env-var-post")
    assert await Store(tmp_path).check(post, "filled-in-deferred-empty-env-var") == (
        {"out": post.outputs[0].path},
        [],
    )


@ports("FillInOutputPathsTest.preservesInputAddressedOutputs")
async def test_a_correct_input_address_passes(tmp_path: Path) -> None:
    drv = golden("filled-in-idempotent")
    assert await Store(tmp_path).check(drv, "filled-in-already") == ({"out": drv.outputs[0].path}, [])


@ports("FillInOutputPathsTest.throwsOnIncorrectInputAddressedPath")
async def test_a_wrong_input_address_is_refused(tmp_path: Path) -> None:
    message = await Store(tmp_path).refusal(golden("bad-path"), "bad-path")
    assert f"derivation has incorrect output '{WRONG}', should be '/nix/store/" in message


@ports("FillInOutputPathsTest.warnsOnIncorrectEnvVarForDeferred")
async def test_a_wrong_variable_of_a_deferred_output_only_warns(tmp_path: Path) -> None:
    """Nix's check never reads the variable of a deferred output (`derivations.cc:470`): it warns of the output."""
    drv = Derivation(
        outputs=[DrvOutput(hash_algo="", hash_value="", output_name="out", path="")],
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"__doc": "Wrong env var for deferred output only warns", "out": WRONG},
    )
    outputs, warnings = await Store(tmp_path).check(drv, "bad-env-var")
    assert outputs == {}
    assert [w.split(",")[0] for w in warnings] == ["warning: derivation has incorrect deferred output"]


@ports("FillInOutputPathsTest.throwsOnMixedOutputTypes")
async def test_mixed_output_types_are_refused(tmp_path: Path) -> None:
    drv = Derivation(
        outputs=[
            DrvOutput(hash_algo="r:sha256", hash_value="", output_name="dev", path=""),
            DrvOutput(hash_algo="", hash_value="", output_name="out", path=""),
        ],
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"__doc": "Mixed output types are a catchable error, not an abort", "out": "", "dev": ""},
    )
    assert "can't mix derivation output types" in await Store(tmp_path).refusal(drv, "mixed-output-types")


@ports("FillInOutputPathsTest.skipsEnvVarsWithBuilderRpc")
async def test_a_builder_rpc_output_needs_no_variable(tmp_path: Path) -> None:
    address = ContentAddress(Method.NAR, "sha256", hashlib.sha256(b"foo").digest())
    path = content_addressed_path(address, "rpc-outputs", [], "/nix/store")
    drv = Derivation(
        outputs=[DrvOutput(hash_algo="r:sha256", hash_value=address.digest.hex(), output_name="out", path=path)],
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"__doc": "builder-rpc-v0 derivations have no output env vars", "requiredSystemFeatures": RPC},
    )
    assert await Store(tmp_path).check(drv, "rpc-outputs") == ({"out": path}, [])


@ports("FillInOutputPathsTest.rejectsBuilderRpcForInputAddressed")
async def test_builder_rpc_is_refused_for_a_deferred_output(tmp_path: Path) -> None:
    """`Type::InputAddressed` holds a deferred output too (`derivations.cc:396`)."""
    drv = Derivation(
        outputs=[DrvOutput(hash_algo="", hash_value="", output_name="out", path="")],
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"__doc": "builder-rpc-v0 requires content addressing", "requiredSystemFeatures": RPC, "out": ""},
    )
    assert f"derivation uses the '{RPC}' feature, which may only be used with content-addressing derivations" in (
        await Store(tmp_path).refusal(drv, "rpc-input-addressed")
    )


@ports("FillInOutputPathsTest.preservesDeferredWithInputDrvs")
async def test_a_deferred_output_on_a_floating_input_stays_deferred(tmp_path: Path) -> None:
    """A floating input has no masked hash (`masked.cc:166`), so its dependent has no address to warn about."""
    store = Store(tmp_path)
    drv = golden("depends-on-drv-pre")
    assert [str(p) for p in drv.input_drvs] == [await store.write(dependency(), "dependency")]
    assert await store.check(drv, "depends-on-drv") == ({}, [])


@ports("FillInOutputPathsTest.throwsOnPatWhenShouldBeDeffered")
async def test_an_input_address_on_a_floating_input_is_refused(tmp_path: Path) -> None:
    store = Store(tmp_path)
    await store.write(dependency(), "dependency")
    message = await store.refusal(golden("bad-depends-on-drv-pre"), "depends-on-drv")
    assert f"derivation has incorrect output '{WRONG}', should be deferred" in message
