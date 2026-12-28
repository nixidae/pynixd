"""Only an answer whose texts are the ones their paths stand for stays in the memos. nixidae/nixidae#2371."""

from __future__ import annotations

import random
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.derivation_env import INLINE_CHARS
from nix_daemon_protocol.store_path import StorePath
from pynixd_store import drv_hash, drv_walk
from pynixd_store.drv_hash import Known, deferred_memo, hashes_as_input, hashes_memo
from pynixd_store.drv_parser import ChildMapNode, Derivation, load_drv_file, parse_store_drv, read_drv_file
from pynixd_store.memo import Found, Memo
from pynixd_store.register import RegistrationError, derivation_outputs, on_disk
from tests.unit.test_drv_walk import FIXED, FLOATING, KNOWN, _drv, _Store

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from pathlib import Path

    from pynixd_store.drv_hash import KeptHashes
    from pynixd_store.store_layout import StoreLayout

pytestmark = pytest.mark.anyio


@pytest.fixture(autouse=True)
def _own_memos(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(drv_hash, "HASHES", hashes_memo())
    monkeypatch.setattr(drv_hash, "DEFERRED", deferred_memo())


@pytest.fixture
def store(tmp_path: Path) -> _Store:
    return _Store(tmp_path)


def _reader(store: _Store, kind: str) -> Callable[[str], Awaitable[Derivation | None]]:
    """The files as a disk store gives them, which walks them on a thread, or one after the other, as a bucket does."""
    if kind == "disk":
        return on_disk(store.layout)

    async def read(path: str) -> Derivation | None:
        return await read_drv_file(path, store.layout)

    return read


async def _ask(store: _Store, top: Derivation, kind: str) -> tuple[bool, dict[str, str] | None]:
    """What a registration asks of *top*, with one table for the request."""
    read, known = _reader(store, kind), Known()
    if kind == "disk":
        await drv_walk.fill(top, store.layout, known)
    deferred = await drv_hash.has_deferred_input(top, read, known=known)
    return deferred.value, await drv_hash.output_hashes(top, read, known=known)


KINDS = pytest.mark.parametrize("kind", ["disk", "bucket"])


@KINDS
async def test_what_a_replaced_file_gave_ends_with_its_request(store: _Store, kind: str) -> None:
    base = store.add("base")
    middle = store.add("middle", base)
    top = _drv("top", middle)
    right = await _ask(store, top, kind)
    _forget(base, middle)

    true_text = store.file(base).read_text()
    store.file(base).write_text(_drv("base", output=FLOATING).serialize())
    assert await _ask(store, top, kind) != right, "the request itself follows the file, as Nix does"
    assert drv_hash.HASHES.peek(base) is drv_hash.HASHES.peek(middle) is None
    assert drv_hash.DEFERRED.peek(base) is drv_hash.DEFERRED.peek(middle) is None

    store.file(base).write_text(true_text)
    assert await _ask(store, top, kind) == right
    assert drv_hash.DEFERRED.peek(middle) is False


def _forget(*paths: str) -> None:
    for path in paths:
        drv_hash.HASHES.forget(path)
        drv_hash.DEFERRED.forget(path)


@KINDS
async def test_a_missing_input_proves_nothing(store: _Store, kind: str) -> None:
    """It answers \"not deferred\" while it is missing, and it can come back with an output nobody knows."""
    floating = store.add("floating", output=FLOATING)
    user = store.add("user", floating)
    text = store.file(floating).read_text()
    store.file(floating).unlink()
    top = _drv("top", user)
    assert await _ask(store, top, kind) == (False, None)

    store.file(floating).write_text(text)
    deferred, hashes = await _ask(store, top, kind)
    assert deferred
    assert hashes is not None


@KINDS
async def test_a_file_that_a_build_made_is_answered_for_and_not_kept(store: _Store, kind: str) -> None:
    """Its path is of a content address with another method, or of its build."""
    made = "/nix/store/434i66dyibz4zshbfhsl8vvwykravahs-made.drv"
    store.file(made).write_text(_drv("made").serialize())
    user = store.add("user", made)
    fine = store.add("fine")

    deferred, hashes = await _ask(store, _drv("top", user, fine), kind)

    assert not deferred
    assert hashes is not None
    assert [drv_hash.HASHES.peek(path) is None for path in (made, user, fine)] == [True, True, False]


@KINDS
async def test_each_file_above_an_unproved_one_is_read_as_often_as_a_proved_one(
    store: _Store, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Ten layers of two files are 1,024 ways down."""
    reads: list[str] = []

    def walked(path: str, layout: StoreLayout) -> Derivation | None:
        reads.append(path)
        return load_drv_file(path, layout)

    async def read(path: str, layout: StoreLayout) -> Derivation | None:
        reads.append(path)
        return await read_drv_file(path, layout)

    monkeypatch.setattr(drv_walk, "load_drv_file", walked)
    monkeypatch.setattr("pynixd_store.register.read_drv_file", read)
    made = "/nix/store/434i66dyibz4zshbfhsl8vvwykravahs-made.drv"
    store.file(made).write_text(_drv("made").serialize())
    below: tuple[str, ...] = (made,)
    for layer in range(10):
        below = (store.add(f"left-{layer}", *below), store.add(f"right-{layer}", *below))
    top = store.add("top", *below)
    disk = on_disk(store.layout)

    async def plain(path: str) -> Derivation | None:
        return await disk(path)

    for _add in range(2):
        reads.clear()
        with pytest.raises(RegistrationError, match="incorrect output"):  # KNOWN is no path of theirs
            await derivation_outputs(top, "/nix/store", (), [], disk if kind == "disk" else plain)
        # One after the other, each of the two questions reads for itself.
        assert len(reads) == (22 if kind == "disk" else 43)
        assert len(set(reads)) == 22
    assert drv_hash.HASHES.stats.entries == drv_hash.DEFERRED.stats.entries == 0


@KINDS
async def test_each_file_is_read_once_for_each_question_when_no_memo_has_room(
    store: _Store, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Ten layers of two files are 1,024 ways down. ``drv_hash_memo_bytes = 0`` is a memo with no room."""
    drv_hash.configure_memos(max_bytes=0, idle_seconds=60)
    reads: list[str] = []

    def walked(path: str, layout: StoreLayout) -> Derivation | None:
        reads.append(path)
        return load_drv_file(path, layout)

    monkeypatch.setattr(drv_walk, "load_drv_file", walked)
    disk = _reader(store, kind)
    below: tuple[str, ...] = (store.add("bottom"),)
    for layer in range(10):
        below = (store.add(f"left-{layer}", *below), store.add(f"right-{layer}", *below))

    async def read(path: str) -> Derivation | None:
        reads.append(path)
        return await disk(path)

    top, known = _drv("top", *below), Known()
    if kind == "disk":
        await drv_walk.fill(top, store.layout, known)
    assert not (await drv_hash.has_deferred_input(top, read, known=known)).value
    assert await drv_hash.output_hashes(top, read, known=known) is not None

    assert len(set(reads)) == 21
    assert len(reads) == (21 if kind == "disk" else 42)


@pytest.mark.parametrize("size", [10, INLINE_CHARS], ids=["small", "large"])
async def test_the_proof_is_of_each_read(size: int) -> None:
    """A large text is parsed once for all paths that hold it."""
    drv = _drv("same")
    drv.env["text"] = "x" * size
    path, raw = str(drv.compute_store_path("same")), drv.serialize().encode()
    other = "/nix/store/434i66dyibz4zshbfhsl8vvwykravahs-same.drv"

    first = await parse_store_drv(other, raw, "/nix/store")
    right = await parse_store_drv(path, raw, "/nix/store")
    again = await parse_store_drv(other, raw, "/nix/store")

    assert first == right == again
    assert [first.proved, right.proved, again.proved] == [False, True, False]


async def test_a_name_that_no_path_can_have_is_not_proved() -> None:
    raw = _drv("x").serialize().encode()
    name = "x" * 220
    drv = await parse_store_drv(f"/nix/store/434i66dyibz4zshbfhsl8vvwykravahs-{name}.drv", raw, "/nix/store")
    assert not drv.proved


async def test_a_registration_keeps_nothing_above_an_answer_that_is_only_half_known(store: _Store) -> None:
    """The memos drop entries one by one. The hashes of *user* stay, and its input is missing when the other is asked."""
    floating = store.add("floating", output=FLOATING)
    user = store.add("user", floating)
    top = await read_drv_file(store.add("top", user), store.layout)
    assert top is not None
    await _ask(store, top, "disk")
    drv_hash.DEFERRED.forget(user)
    drv_hash.DEFERRED.forget(floating)
    store.file(floating).unlink()

    read = on_disk(store.layout)
    deferred = await drv_hash.has_deferred_input(top, read)
    assert not deferred.value
    assert await hashes_as_input(top, read, deferred) is None


@pytest.mark.parametrize("deferred_first", [True, False])
@pytest.mark.parametrize("fault", ["missing", "damaged", "unreadable"])
@KINDS
async def test_a_fault_beside_a_floating_input_is_refused_as_before(
    store: _Store, kind: str, fault: str, deferred_first: bool
) -> None:
    """The floating one ends the first question, so a fault behind it is not seen. The parse sorts no input."""
    floating = store.add("floating", output=FLOATING)
    faulty = store.add("faulty")
    match fault:
        case "missing":
            store.file(faulty).unlink()
        case "damaged":
            store.file(faulty).write_text("Derive(")
        case _:
            store.file(faulty).unlink()
            store.file(faulty).mkdir()
    order = [floating, faulty] if deferred_first else [faulty, floating]
    top = Derivation(
        outputs=[KNOWN],
        input_drvs={StorePath(path=path): ["out"] for path in order},
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"out": KNOWN.path},
    )
    read = _reader(store, kind)

    async def reader(path: str) -> Derivation | None:
        return top if path == "/nix/store/434i66dyibz4zshbfhsl8vvwykravahs-top.drv" else await read(path)

    with pytest.raises(Exception, match=r".") as refused:  # noqa: PT011 -- the message is what is compared
        await derivation_outputs("/nix/store/434i66dyibz4zshbfhsl8vvwykravahs-top.drv", "/nix/store", (), [], reader)
    messages = {"damaged": "error parsing derivation", "unreadable": "regular file"}
    expected = "should be deferred" if deferred_first or fault == "missing" else messages[fault]
    assert expected in str(refused.value)


async def test_callers_that_wait_share_an_unproved_answer_and_the_next_one_asks_again() -> None:
    memo: Memo[int] = Memo(max_bytes=100, idle_seconds=60, sizeof=lambda _: 1)
    asked = 0
    answers: list[Found[int] | None] = []

    async def compute() -> Found[int]:
        nonlocal asked
        asked += 1
        await anyio.lowlevel.checkpoint()
        return Found(asked, proved=False)

    async def ask() -> None:
        answers.append(await memo.get_or_find("key", compute))

    async with anyio.create_task_group() as group:
        for _ in range(3):
            group.start_soon(ask)
    await ask()

    assert answers == [Found(1, proved=False)] * 3 + [Found(2, proved=False)]
    assert memo.peek("key") is None


def _make_dynamic(drv: Derivation) -> None:
    """*drv* uses what its first input's output builds."""
    path = next(iter(drv.input_drvs))
    del drv.input_drvs[path]
    drv.is_dynamic = True
    drv.dynamic_input_drvs = {
        path: ChildMapNode(outputs=[], children={"out": ChildMapNode(outputs=["out"], children={})})
    }


class _World:
    """Eight derivations, some floating, fixed or dynamic, whose files change while their paths do not."""

    def __init__(self, store: _Store, rng: random.Random) -> None:
        self.store, self.rng = store, rng
        self.texts: dict[str, str] = {}
        self.wrong: dict[str, str] = {}
        paths: list[str] = []
        for number in range(8):
            inputs = rng.sample(paths, min(len(paths), rng.randint(0, 3)))
            # A fixed output has its name checked, so all of them have FIXED's.
            output = rng.choices([KNOWN, FLOATING, FIXED], [6, 2, 2])[0]
            name = f"n{number}" if output is not FIXED else "fetched"
            drv = _drv(name, *inputs, output=output)
            drv.env["number"] = str(number)
            if inputs and output is KNOWN and rng.random() < 0.2:
                _make_dynamic(drv)
            path = store.write(name, drv)
            self.texts[path] = store.file(path).read_text()
            other = rng.choice(
                [o for o in (KNOWN, FLOATING, FIXED) if o is not output and (o is FIXED) <= (name == "fetched")]
            )
            wrong = _drv(name, *inputs[1:], output=other)
            if inputs[1:] and rng.random() < 0.3:
                _make_dynamic(wrong)
            self.wrong[path] = wrong.serialize()
            paths.append(path)
        self.paths = paths
        self.hashes: dict[str, KeptHashes] = {}
        self.deferred: dict[str, bool] = {}

    async def learn(self) -> None:
        """The right answers, from the texts that the paths stand for, with no memory."""

        async def read(path: str) -> Derivation | None:
            return await parse_store_drv(path, self.texts[path].encode(), "/nix/store")

        for path in self.paths:
            hashes = await drv_hash._compute_closure_hashes(path, read, hashes_memo(), Known())
            deferred = await drv_hash._is_deferred(path, read, deferred_memo(), Known())
            assert hashes is not None
            assert deferred is not None
            assert hashes.proved
            assert deferred.proved
            self.hashes[path], self.deferred[path] = hashes.value, deferred.value

    async def step(self) -> str:
        path = self.rng.choice(self.paths)
        file = self.store.file(path)
        match self.rng.randrange(9):
            case 0:
                file.write_text(self.wrong[path])
                return f"replace {path}"
            case 1:
                file.write_text("Derive(")
                return f"damage {path}"
            case 2:
                file.unlink(missing_ok=True)
                return f"delete {path}"
            case 3 | 4:
                file.write_text(self.texts[path])
                return f"repair {path}"
            case 5:
                if self.rng.random() < 0.5:
                    drv_hash.HASHES.forget(path)
                else:
                    drv_hash.DEFERRED.forget(path)
                return f"evict {path}"
            case 6:
                read = on_disk(self.store.layout)
                try:
                    drv = await read(path)
                    kept = None
                    if drv is not None:
                        kept = await hashes_as_input(drv, read, await drv_hash.has_deferred_input(drv, read))
                except Exception as error:  # noqa: BLE001 -- a damaged file refuses the add
                    return f"refused {path}: {error}"
                drv_hash.remember(path, kept)
                return f"register {path}"
            case _:
                kind = self.rng.choice(["disk", "bucket"])
                try:
                    await _ask(self.store, _drv("top", path), kind)
                except Exception as error:  # noqa: BLE001 -- as above
                    return f"failed {path}: {error}"
                return f"ask {kind} {path}"


@pytest.mark.parametrize("seed", range(20))
async def test_every_entry_is_right_whatever_happens_to_the_files(store: _Store, seed: int) -> None:
    world = _World(store, random.Random(seed))
    await world.learn()
    done: list[str] = []
    seen = 0
    for _ in range(150):
        done.append(await world.step())
        for path in world.paths:
            if (hashes := drv_hash.HASHES.peek(path)) is not None:
                seen += 1
                assert hashes == world.hashes[path], done
            if (deferred := drv_hash.DEFERRED.peek(path)) is not None:
                assert deferred is world.deferred[path], done
    assert seen, "the memos were in use"
