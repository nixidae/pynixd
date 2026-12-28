"""A registered derivation's hashes are kept, so the next derivation that uses it reads no file for them.

An evaluation adds a derivation right before the ones that use it. nixidae/nixidae#2364.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.derivation_env import INLINE_CHARS
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd_store import drv_hash, register
from pynixd_store.add import add_dump
from pynixd_store.content_address import Method
from pynixd_store.drv_hash import (
    DEFERRED,
    HASHES,
    Known,
    deferred_memo,
    hashes_as_input,
    hashes_memo,
    make_output_path,
    output_hashes,
)
from pynixd_store.drv_parser import Derivation, parse_drv, parse_store_drv, read_drv_file
from pynixd_store.memo import Found
from pynixd_store.source import Pieces
from pynixd_store.store_path import DrvOutput
from tests.unit.test_add_transactional import _failing, _wrap_commit
from tests.unit.test_drv_hash import _SAME_FOD, BASE_PATH, BASE_TEXT, TOP_TEXT, TWO_FOD_A
from tests.unit.test_import_off_loop import _engine, _pieces

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd_store.engine import StoreEngine
    from pynixd_store.store_layout import StoreLayout

pytestmark = pytest.mark.anyio

FOD_TEXT = _SAME_FOD.format(tag="a")
NOT_DEFERRED = Found(value=False, proved=True)


@pytest.fixture(autouse=True)
def _own_memos(monkeypatch: pytest.MonkeyPatch) -> None:
    """The process's memos hold what other tests registered."""
    monkeypatch.setattr(drv_hash, "HASHES", hashes_memo())
    monkeypatch.setattr(drv_hash, "DEFERRED", deferred_memo())


def _unknown_output(hash_algo: str, hash_value: str = "") -> Derivation:
    return Derivation(
        outputs=[DrvOutput(hash_algo=hash_algo, hash_value=hash_value, output_name="out", path="")],
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"out": ""},
    )


async def _stored(drv: Derivation, name: str = "x") -> Derivation:
    """*drv* as a store reads it, from the path that its text gives."""
    path = str(drv.compute_store_path(name))
    parsed = await parse_store_drv(path, drv.serialize().encode(), "/nix/store")
    assert parsed.proved
    return parsed


async def _read(path: str) -> Derivation | None:
    return await _stored(parse_drv(BASE_TEXT), "drv-hash-base") if path == BASE_PATH else None


@pytest.mark.parametrize("text", [BASE_TEXT, TOP_TEXT, FOD_TEXT], ids=["no-input", "with-input", "fixed-output"])
async def test_the_kept_answers_are_those_of_a_read(text: str) -> None:
    parsed = await _stored(parse_drv(text), parse_drv(text).env["name"])

    async def read(path: str) -> Derivation | None:
        return parsed if path == "asked" else await _read(path)

    kept = await hashes_as_input(parsed, read, NOT_DEFERRED, hashes_memo())

    assert kept is not None
    assert Found(kept, proved=True) == await drv_hash._compute_closure_hashes("asked", read, hashes_memo(), Known())
    answer = await drv_hash._is_deferred("asked", read, drv_hash.DEFERRED, Known())
    assert answer == NOT_DEFERRED, "what `remember` keeps"


@pytest.mark.parametrize(
    "drv",
    [_unknown_output("r:sha256"), _unknown_output(""), _unknown_output("r:sha256", "impure")],
    ids=["floating", "deferred", "impure"],
)
async def test_a_derivation_whose_outputs_are_unknown_is_not_kept(drv: Derivation) -> None:
    """Its dependents are deferred, so the kept answer would be wrong for it: a walk reads it."""
    drv = await _stored(drv)
    assert await hashes_as_input(drv, _read, NOT_DEFERRED, hashes_memo()) is None

    async def read(path: str) -> Derivation | None:
        del path
        return drv

    assert await drv_hash._is_deferred("asked", read, drv_hash.DEFERRED, Known()) == Found(value=True, proved=True)


async def test_a_large_derivation_is_not_hashed_ahead(monkeypatch: pytest.MonkeyPatch) -> None:
    """28 MB of manifest would be printed and hashed for nothing: `test_large_derivation` counts it."""
    parsed = parse_drv(BASE_TEXT)
    parsed.env["text"] = "x" * INLINE_CHARS
    parsed = await _stored(parsed)
    monkeypatch.setattr(Derivation, "hash_derivation_modulo", lambda *_a, **_k: pytest.fail("hashed"))

    assert await hashes_as_input(parsed, _read, NOT_DEFERRED, hashes_memo()) is None


async def _add(engine: StoreEngine, name: str, text: str, references: frozenset[str] = frozenset()) -> str:
    async def root(path: str) -> None:
        del path

    return await add_dump(engine, name, Method.TEXT, "sha256", references, Pieces(_pieces(text.encode())), root=root)


async def test_an_add_reads_no_input_that_was_added_before(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    reads: list[str] = []

    async def counting(path: str, layout: StoreLayout) -> Derivation | None:
        reads.append(path)
        return await read_drv_file(path, layout)

    monkeypatch.setattr(register, "read_drv_file", counting)
    async with _engine(tmp_path / "root") as engine:
        assert await _add(engine, "drv-hash-base.drv", BASE_TEXT) == BASE_PATH
        assert await _add(engine, "same-fod.drv", FOD_TEXT) == TWO_FOD_A
        reads.clear()
        top = await _add(engine, "drv-hash-top.drv", TOP_TEXT, frozenset({BASE_PATH}))

    assert reads == [top], "its own file alone"


async def test_a_refused_registration_keeps_no_hash(tmp_path: Path) -> None:
    async with _engine(tmp_path / "root") as engine:
        _wrap_commit(engine, _failing)
        with pytest.raises(RuntimeError, match="refused the row"):
            await _add(engine, "drv-hash-base.drv", BASE_TEXT)

    assert drv_hash.HASHES.get(BASE_PATH) is None
    assert drv_hash.DEFERRED.get(BASE_PATH) is None


def _no_content_address(path: str) -> ValidPathInfo:
    """What a trusted client can send: nothing ties the text to the path."""
    return ValidPathInfo(
        path=StorePath(path=path),
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash="0" * 64),
            references=set(),
            registration_time=Time(ts=1),
            nar_size=8,
            ultimate=False,
            sigs=set(),
            ca=ContentAddress(value=""),
        ),
    )


async def _other_text() -> str:
    """A valid derivation of the same name as ``BASE_TEXT`` with another builder script, so another output path."""
    text = BASE_TEXT.replace("echo base", "echo other")
    hashes = await output_hashes(parse_drv(text), _read, hashes_memo())
    assert hashes is not None
    old = parse_drv(BASE_TEXT).outputs[0].path
    return text.replace(old, make_output_path("out", bytes.fromhex(hashes["out"]), "drv-hash-base", "/nix/store"))


@pytest.mark.parametrize("known", [True, False], ids=["input-addressed", "deferred"])
async def test_another_text_at_the_same_path_is_not_kept(tmp_path: Path, known: bool) -> None:
    """It would answer for a text that the path does not stand for, also after a repair. nixidae/nixidae#2371."""
    text = await _other_text() if known else BASE_TEXT.replace(parse_drv(BASE_TEXT).outputs[0].path, "")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, "drv-hash-base.drv", BASE_TEXT)
        before = drv_hash.HASHES.get(BASE_PATH)
        file = anyio.Path(engine.layout.real_store_dir / StorePath(path=BASE_PATH).name)
        await file.chmod(0o644)
        await file.write_text(text)
        await engine.register_valid_paths([_no_content_address(BASE_PATH)])

    assert before is not None
    assert drv_hash.HASHES.get(BASE_PATH) is None
    assert drv_hash.DEFERRED.get(BASE_PATH) is None


async def test_the_process_memo_bounds_what_registrations_keep() -> None:
    """The memo that a walk fills: 256 MiB, the least recently used out first."""
    assert HASHES.max_bytes == DEFERRED.max_bytes == drv_hash.DEFAULT_MEMO_BYTES
    drv_hash.HASHES.configure(max_bytes=2_000, idle_seconds=3600)
    for number in range(100):
        drv_hash.remember(f"/nix/store/{number:032}-x.drv", ("out", "0" * 64))
    assert drv_hash.HASHES.stats.bytes <= 2_000
    assert await output_hashes(parse_drv(TOP_TEXT), _read, drv_hash.HASHES) is not None
