"""A registration reads the inputs it does not know in one walk on a worker thread. nixidae/nixidae#2364."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.store_path import StorePath
from pynixd_store import drv_hash, drv_walk
from pynixd_store.content_address import content_addressed_path, fixed_output_address
from pynixd_store.drv_hash import Known, deferred_memo, hashes_memo
from pynixd_store.drv_parser import ChildMapNode, Derivation, DerivationFormatError, load_drv_file, read_drv_file
from pynixd_store.register import RegistrationError, derivation_outputs, on_disk
from pynixd_store.store_layout import StoreLayout
from pynixd_store.store_path import DrvOutput

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.anyio

ABSENT = "/nix/store/434i66dyibz4zshbfhsl8vvwykravahs-absent.drv"
FIXED = DrvOutput(
    hash_algo="sha256",
    hash_value="0" * 64,
    output_name="out",
    path=content_addressed_path(fixed_output_address("sha256", "0" * 64), "fetched", (), "/nix/store"),
)
FLOATING = DrvOutput(hash_algo="r:sha256", hash_value="", output_name="out", path="")
KNOWN = DrvOutput(
    hash_algo="", hash_value="", output_name="out", path="/nix/store/d69pwdv3lma9vw5hgd09hlcnv484j307-known"
)


def _memos(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(drv_hash, "HASHES", hashes_memo())
    monkeypatch.setattr(drv_hash, "DEFERRED", deferred_memo())


@pytest.fixture(autouse=True)
def _own_memos(monkeypatch: pytest.MonkeyPatch) -> None:
    _memos(monkeypatch)


def _kept() -> tuple[dict[str, object], dict[str, object]]:
    hashes, deferred = drv_hash.HASHES, drv_hash.DEFERRED
    return {k: hashes.peek(k) for k in hashes._entries}, {k: deferred.peek(k) for k in deferred._entries}


class _Store:
    def __init__(self, root: Path) -> None:
        self.layout = StoreLayout.chroot(root)
        self.layout.real_store_dir.mkdir(parents=True)

    def add(self, name: str, *inputs: str, output: DrvOutput = KNOWN, names: tuple[str, ...] = ("out",)) -> str:
        return self.write(name, _drv(name, *inputs, output=output, names=names))

    def write(self, name: str, drv: Derivation) -> str:
        path = str(drv.compute_store_path(name))
        self.file(path).write_text(drv.serialize())
        return path

    def file(self, path: str) -> Path:
        return self.layout.real_store_dir / StorePath(path=path).name


def _drv(name: str, *inputs: str, output: DrvOutput = KNOWN, names: tuple[str, ...] = ("out",)) -> Derivation:
    return Derivation(
        outputs=[output],
        input_drvs={StorePath(path=path): list(names) for path in inputs},
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"name": name, "out": output.path},
    )


@pytest.fixture
def store(tmp_path: Path) -> _Store:
    return _Store(tmp_path)


def _diamond(store: _Store) -> Derivation:
    base = store.add("base")
    left, right = store.add("left", base), store.add("right", base)
    return _drv("top", left, right, base)


def _fetched(store: _Store) -> Derivation:
    """The input of a fixed output is not in the store, and nothing asks for it."""
    return _drv("top", store.add("user", store.add("fetched", ABSENT, output=FIXED)))


def _floating(store: _Store) -> Derivation:
    return _drv("top", store.add("user", store.add("floating", output=FLOATING)), store.add("plain"))


def _dynamic(store: _Store) -> Derivation:
    producer = store.add("producer", output=FLOATING)
    user = _drv("user", store.add("plain"))
    user.is_dynamic = True
    user.dynamic_input_drvs = {
        StorePath(path=producer): ChildMapNode(outputs=[], children={"out": ChildMapNode(outputs=["out"], children={})})
    }
    return _drv("top", store.write("user", user))


@pytest.mark.parametrize("closure", [_diamond, _fetched, _floating, _dynamic])
@pytest.mark.parametrize("seconds", [drv_walk.SLICE_SECONDS, 0.0], ids=["one-slice", "a-slice-per-step"])
async def test_the_walk_keeps_what_the_readers_would(
    store: _Store, monkeypatch: pytest.MonkeyPatch, closure: object, seconds: float
) -> None:
    assert callable(closure)
    top = closure(store)
    monkeypatch.setattr(drv_walk, "SLICE_SECONDS", seconds)
    known = Known()
    await drv_walk.fill(top, store.layout, known)
    hashes, deferred = _kept()
    assert all(found.proved for found in (*known.hashes.values(), *known.deferred.values())), "each text is its path's"

    async def read(path: str) -> Derivation | None:
        pytest.fail(f"the walk left {path} to be read")

    answers = await drv_hash.has_deferred_input(top, read), await drv_hash.output_hashes(top, read)

    _memos(monkeypatch)
    reader = on_disk(store.layout)
    assert answers == (await drv_hash.has_deferred_input(top, reader), await drv_hash.output_hashes(top, reader))
    old_hashes, old_deferred = _kept()
    assert hashes == old_hashes
    # The check for a deferred input ends at the first one it finds.
    assert deferred.items() >= old_deferred.items()
    assert deferred.keys() == hashes.keys()


async def _refusal(store: _Store, top: Derivation) -> Exception:
    path = store.write("top", top)
    with pytest.raises((RegistrationError, DerivationFormatError)) as refused:
        await derivation_outputs(path, "/nix/store", (), [], on_disk(store.layout))
    return refused.value


async def test_an_input_that_gives_no_answer_is_not_kept_and_is_still_refused(store: _Store) -> None:
    """Nor is anything above it: a guess there would make a wrong output path pass."""
    good = store.add("good")
    broken = store.add("broken")
    store.file(broken).write_text("Derive(")
    cases = {
        "cannot hash the inputs": (ABSENT, ("out",)),
        "error parsing derivation": (broken, ("out",)),
        "cannot hash the inputs of": (good, ("doc",)),
    }
    for number, (message, (path, names)) in enumerate(cases.items()):
        user = store.add(f"user-{number}", path, names=names)
        assert message in str(await _refusal(store, _drv(f"top-{number}", good, user)))
        assert drv_hash.HASHES.peek(user) is None
        assert drv_hash.DEFERRED.peek(good) is False


@pytest.mark.parametrize("seconds", [drv_walk.SLICE_SECONDS, 0.0], ids=["one-slice", "a-slice-per-step"])
async def test_adds_at_once_read_each_input_once_and_off_the_loop(
    store: _Store, monkeypatch: pytest.MonkeyPatch, seconds: float
) -> None:
    """With a slice per step the walks take turns in the middle of the chain, where each holds half-read inputs."""
    path = store.add("base")
    for number in range(30):
        path = store.add(f"step-{number}", path)
    reads: list[str] = []
    threads: set[int] = set()

    def counting(path: str, layout: StoreLayout) -> Derivation | None:
        reads.append(path)
        threads.add(threading.get_ident())
        return load_drv_file(path, layout)

    async def none_left(path: str, layout: StoreLayout) -> Derivation | None:
        assert path in tops, "the walk left an input to be read"
        return await read_drv_file(path, layout)

    monkeypatch.setattr(drv_walk, "SLICE_SECONDS", seconds)
    monkeypatch.setattr(drv_walk, "load_drv_file", counting)
    monkeypatch.setattr("pynixd_store.register.read_drv_file", none_left)
    tops = [store.write(f"top-{number}", _drv(f"top-{number}", path)) for number in range(8)]

    async def add(top: str) -> None:
        with pytest.raises(RegistrationError, match="incorrect output"):  # KNOWN is no path of theirs
            await derivation_outputs(top, "/nix/store", (), [], on_disk(store.layout))

    async with anyio.create_task_group() as group:
        for top in tops:
            group.start_soon(add, top)

    assert len(reads) == len(set(reads)) == 31
    assert threading.get_ident() not in threads
    assert drv_hash.HASHES.stats.filled == 31


async def test_a_bound_that_holds_the_hashes_of_a_closure_holds_its_deferred_answers_too(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The walk needs both answers for an input, or it reads the file again. nixidae/nixidae#2399."""
    count = 50
    reads: list[str] = []

    def counting(path: str, layout: StoreLayout) -> Derivation | None:
        reads.append(path)
        return load_drv_file(path, layout)

    monkeypatch.setattr(drv_walk, "load_drv_file", counting)
    drv_hash.configure_memos(max_bytes=count * 500, idle_seconds=3600)
    top = _drv("top", *(store.add(f"input-{number}") for number in range(count)))

    await drv_walk.fill(top, store.layout, Known())
    assert len(reads) == count
    assert drv_hash.HASHES.stats.evictions == 0, "the bound is large enough for the hashes"
    await drv_walk.fill(top, store.layout, Known())
    assert len(reads) == count


async def test_a_registration_during_the_walk_wins(store: _Store, monkeypatch: pytest.MonkeyPatch) -> None:
    """The walk may have read the file before the registration replaced it."""
    base = store.add("base")
    newer = ("out", "f" * 64)
    advance = drv_walk._Walk.advance

    def registered_meanwhile(walk: drv_walk._Walk, seconds: float) -> object:
        found = advance(walk, seconds)
        anyio.from_thread.run_sync(lambda: drv_hash.remember(base, newer))
        return found

    monkeypatch.setattr(drv_walk._Walk, "advance", registered_meanwhile)
    await drv_walk.fill(_drv("top", base), store.layout, Known())

    assert drv_hash.HASHES.peek(base) == newer
