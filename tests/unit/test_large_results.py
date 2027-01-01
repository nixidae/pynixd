"""What a machine puts into the bucket of its pool after a build, and what a bad bucket costs. ``pynixd/large_results.py``."""

from __future__ import annotations

import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import anyio.lowlevel
import anyio.to_thread
import pytest
from aiohttp import web

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd import large_results
from pynixd.config import ImpureCacheBucketSpec
from pynixd.exceptions import CacheFault
from pynixd.large_results import RESULTS, STALL_SECONDS, LargeResults, Watched
from pynixd.serde import StorePath
from pynixd.store import s3_binary_cache
from pynixd.store.binary_cache import BinaryCacheStore, StagedNar
from pynixd.store.s3_binary_cache import PoolResultsStore
from pynixd.store.s3_bucket import S3Bucket
from pynixd.write_router import Signatures
from pynixd_store.source import Pieces
from tests._conftest.signed_bucket import signed_bucket
from tests.unit.test_builder_holds_inputs import _info as path_info

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable
    from pathlib import Path

    from pynixd_store.source import Source
    from tests._conftest.signed_bucket import SignedBucket

pytestmark = pytest.mark.anyio

LARGE = 1000
INPUT = 100


def _info(name: str, size: int, *references: str, signed: bool = False, ca: str = "") -> ValidPathInfo:
    info = path_info(_path(name))
    update = {
        "nar_size": size,
        "references": {StorePath(_path(r)) for r in references},
        "sigs": {Signature(name="controller", signature="x")} if signed else set[Signature](),
        "ca": ContentAddress(value=ca),
    }
    return ValidPathInfo(path=info.path, info=info.info.model_copy(update=update))


def _path(name: str) -> str:
    return f"/nix/store/{name[0] * 32}-{name}"


class _Cache(BinaryCacheStore):
    """A cache that notes what it gets. *slow* runs before each NAR is there."""

    def __init__(self) -> None:
        self.events: list[str] = []
        self.slow: Callable[[str], Awaitable[None]] | None = None
        self.is_open = True

    async def start(self, sync_paths: bool = True) -> None:
        raise AssertionError(sync_paths)

    async def close(self) -> None:
        raise AssertionError

    @property
    def opened(self) -> bool:
        return self.is_open

    async def _get_file(self, name: str) -> str | None:
        raise AssertionError(name)

    def stream_nar(self, narinfo: Any) -> AsyncGenerator[bytes]:
        raise AssertionError(narinfo)

    async def stage_nar(self, info: ValidPathInfo, nar: Source, *, sign: bool = True) -> StagedNar:
        while await nar.read(1 << 16):
            pass
        name = str(info.path)[44:]
        if self.slow is not None:
            await self.slow(name)
        self.events.append(f"nar {name}")
        return cast("StagedNar", info)

    async def publish(self, staged: StagedNar) -> None:
        self.events.append(f"narinfo {str(cast('ValidPathInfo', staged).path)[44:]}")


class _Machine:
    """A machine that built *closure*, references first, and whose other caches have *there*, *distrusted* with a foreign key."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        closure: list[ValidPathInfo],
        *,
        there: set[str] = frozenset(),  # type: ignore[assignment]  # an empty default
        distrusted: set[str] = frozenset(),  # type: ignore[assignment]  # an empty default
    ) -> None:
        self.cache = _Cache()
        self.said: list[str] = []
        self.asked = 0
        self.there = set(there)
        self.unanswered: dict[str, str] = {}
        infos = {info.path: info for info in closure}

        async def query_path_info(path: StorePath) -> ValidPathInfo | None:
            return infos.get(path)

        async def query_closure_with_info(paths: set[StorePath]) -> list[ValidPathInfo]:
            found, todo = set[StorePath](), set(paths)
            while todo:
                path = todo.pop()
                found.add(path)
                todo |= {StorePath(str(reference)) for reference in infos[path].info.references} - found
            return [info for info in closure if info.path in found]

        async def read_nar(path: StorePath, size: int) -> AsyncGenerator[bytes]:
            del path
            yield b"x" * size

        async def get_substituters(path: StorePath, stores: tuple[object, ...]) -> list[SimpleNamespace]:
            del stores
            self.asked += 1
            await self.answer()
            name = str(path)[44:]
            here = SimpleNamespace(substituter=SimpleNamespace(trusted=False), path_info=infos[path])
            return [here] if name in {*self.there, *distrusted} else []

        async def ask_every_cache(hash_part: str) -> tuple[list[object], dict[str, str]]:
            self.asked += 1
            await self.answer()
            [info] = [info for info in closure if info.path.hash_part() == hash_part]
            if str(info.path)[44:] not in {*self.there, *distrusted}:
                return [], dict(self.unanswered)
            narinfo = SimpleNamespace(path=info.path, valid_path_info=info)
            return [(SimpleNamespace(trusted=False), None, narinfo)], dict(self.unanswered)

        async def signatures(info: ValidPathInfo, keys: dict[str, str]) -> Signatures:
            del keys
            return Signatures.UNTRUSTED if str(info.path)[44:] in distrusted else Signatures.TRUSTED

        async def held(kinds: set[str], paths: list[str]) -> set[str]:
            del kinds
            return {path for path in paths if path[44:] in self.unvouched}

        self.unvouched: set[str] = set()
        monkeypatch.setattr(large_results, "write_router", lambda _store: SimpleNamespace(signatures=signatures))
        queue = SimpleNamespace(
            substituters=lambda: (), get_substituters=get_substituters, ask_every_cache=ask_every_cache
        )
        self.stores: dict[object, object] = {RESULTS: self.cache}
        self.local = SimpleNamespace(
            query_path_info=query_path_info,
            query_closure_with_info=query_closure_with_info,
            read_nar=read_nar,
            db=SimpleNamespace(held_by=SimpleNamespace(held=held)),
        )
        ctx = SimpleNamespace(
            local_store=self.local,
            stores=self.stores,
            started=lambda _store: True,
            scheduler=SimpleNamespace(substitution_queue=queue),
        )
        self.results = LargeResults(cast("Any", ctx), LARGE, INPUT)

    async def answer(self) -> None:
        """What a question to a cache waits for."""

    async def publish(self, *names: str) -> None:
        async def say(text: str) -> None:
            self.said.append(text)

        await self.results.publish({StorePath(_path(name)) for name in names}, say)

    async def publish_inputs(self, *names: str) -> list[str]:
        """The events of this call alone."""

        async def say(text: str) -> None:
            self.said.append(text)

        before = len(self.cache.events)
        await self.results.publish_inputs({StorePath(_path(name)) for name in names}, say)
        return self.cache.events[before:]


CLOSURE = [_info("libc", 10), _info("tool", 20, "libc"), _info("big", LARGE, "tool"), _info("dev", 5, "tool")]


async def test_a_large_result_goes_with_what_no_other_cache_has(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3], there={"libc"})
    await machine.publish("big")
    assert set(machine.cache.events[:2]) == {"nar tool", "nar big"}
    assert machine.cache.events[2:] == ["narinfo tool", "narinfo big"], "a machine that sees one finds its references"
    assert "(2 paths, " in machine.said[-1]


async def test_the_small_outputs_of_the_same_build_go_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """A machine that lacks one of them has to build."""
    machine = _Machine(monkeypatch, CLOSURE, there={"libc", "tool"})
    await machine.publish("big", "dev")
    assert machine.cache.events[2:] == ["narinfo big", "narinfo dev"]


async def test_nothing_goes_that_nobody_may_sign(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3])
    machine.unvouched = {"tool"}
    await machine.publish("big")
    assert machine.cache.events == []
    assert "nobody may sign" in machine.said[-1]
    machine.unvouched.clear()
    await machine.publish("big")
    assert machine.cache.events[-1] == "narinfo big", "that is no fault of the bucket"


async def test_a_path_under_a_key_that_the_machine_does_not_trust_goes_too(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3], there={"tool"}, distrusted={"libc"})
    await machine.publish("big")
    assert machine.cache.events[2:] == ["narinfo libc", "narinfo big"]


async def test_a_small_result_asks_nobody(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, CLOSURE)
    await machine.publish("dev", "tool")
    assert (machine.asked, machine.cache.events, machine.said) == (0, [], [])


async def test_a_result_that_a_cache_has_already_is_not_written(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3], there={"libc", "tool", "big"})
    await machine.publish("big")
    assert (machine.cache.events, machine.said) == ([], [])


async def test_a_bucket_that_fails_says_so_and_is_left_out_for_a_while(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3])

    async def refuse(name: str) -> None:
        if name == "tool":
            raise CacheFault("HTTP 403")

    machine.cache.slow = refuse
    await machine.publish("big")
    assert "HTTP 403" in machine.said[-1]
    assert not [event for event in machine.cache.events if event.startswith("narinfo")]
    machine.cache.slow = None
    machine.cache.events.clear()
    await machine.publish("big")
    assert machine.cache.events == [], "the next build pays the wait again"
    monkeypatch.setattr(machine.results, "_closed_until", 0.0)
    await machine.publish("big")
    assert machine.cache.events[-1] == "narinfo big"


async def test_a_bucket_that_did_not_open_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3])
    machine.cache.is_open = False
    await machine.publish("big")
    assert "could not open" in machine.said[-1]
    machine.cache.is_open = True
    await machine.publish("big")
    assert machine.cache.events[-1] == "narinfo big", "the cache opens by itself, so no pause"
    other = _Machine(monkeypatch, CLOSURE[:3])
    other.stores.clear()
    await other.publish("big")
    assert "could not open" in other.said[-1]


@pytest.mark.parametrize("limit", ["STALL_SECONDS", "LIMIT_SECONDS"])
async def test_a_bucket_that_never_answers_holds_the_build_for_a_limited_time(
    monkeypatch: pytest.MonkeyPatch, limit: str
) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3])
    monkeypatch.setattr(large_results, limit, 0.05)
    machine.cache.slow = lambda _name: anyio.sleep_forever()
    with anyio.fail_after(5):
        await machine.publish("big")
    assert "it took too long" in machine.said[-1]


async def test_a_cache_that_never_answers_a_question_holds_the_build_for_a_limited_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3])
    monkeypatch.setattr(large_results, "STALL_SECONDS", 0.05)
    monkeypatch.setattr(machine, "answer", anyio.sleep_forever)
    with anyio.fail_after(5):
        await machine.publish("big")
    assert "it took too long" in machine.said[-1]


async def test_a_read_that_ends_after_the_time_ran_out_fails_no_build(monkeypatch: pytest.MonkeyPatch) -> None:
    """A read in a worker thread cannot be cancelled: it still ends, and then gives its data."""
    machine = _Machine(monkeypatch, CLOSURE[:3], there={"libc", "tool"})
    monkeypatch.setattr(large_results, "STALL_SECONDS", 0.05)

    async def read_nar(path: StorePath, size: int) -> AsyncGenerator[bytes]:
        del path
        await anyio.to_thread.run_sync(time.sleep, 0.2)
        yield b"x" * size

    monkeypatch.setattr(machine.local, "read_nar", read_nar)
    await machine.publish("big")
    assert "it took too long" in machine.said[-1]
    assert "narinfo big" not in machine.cache.events


async def test_a_slow_upload_that_moves_is_no_stall() -> None:
    async def pieces() -> AsyncGenerator[bytes]:
        yield b"x"

    with anyio.CancelScope(deadline=anyio.current_time() + 1) as stall:
        assert await Watched(Pieces(pieces()), stall).read(5) == b"x"
        assert stall.deadline > anyio.current_time() + STALL_SECONDS - 5


async def test_a_cancelled_build_ends_its_publication(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, CLOSURE[:3])
    waiting = anyio.Event()

    async def wait(_name: str) -> None:
        waiting.set()
        await anyio.sleep_forever()

    machine.cache.slow = wait
    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(machine.publish, "big")
            await waiting.wait()
            tg.cancel_scope.cancel()
    assert len(machine.said) == 1, "a cancel is no fault of the bucket"
    machine.cache.slow = None
    await machine.publish("big")
    assert machine.cache.events[-1] == "narinfo big"


def _written(*names: str) -> list[str]:
    return [event for name in names for event in (f"nar {name}", f"narinfo {name}")]


INPUTS = [
    _info("libc", 10, signed=True),
    _info("header", 10, signed=True),
    _info("rust", INPUT, "libc", signed=True),
    _info("source", INPUT, ca="fixed:r:sha256:x"),
    _info("part", INPUT - 1, "header", signed=True),
]


async def test_a_large_input_goes_with_what_it_refers_to(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, INPUTS)
    assert await machine.publish_inputs("rust", "source", "part") == _written("libc", "rust", "source")
    assert "put 3 inputs" in machine.said[-1]
    asked = machine.asked
    assert await machine.publish_inputs("rust", "source", "part") == []
    assert machine.asked == asked, "a second build on the machine asks no cache"


async def test_an_input_that_a_cache_has_stays_and_its_reference_that_none_has_goes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rule of the bucket deleted the reference, and without it no machine can take the large one."""
    machine = _Machine(monkeypatch, INPUTS, there={"rust", "source"})
    assert await machine.publish_inputs("rust", "source") == _written("libc")


async def test_no_input_goes_that_nobody_vouches_for(monkeypatch: pytest.MonkeyPatch) -> None:
    closure = [
        _info("bare", 10),
        _info("user", INPUT, "bare", signed=True),
        _info("over", INPUT, "user", signed=True),
        _info("plugin", INPUT, signed=True),
        _info("good", INPUT, signed=True),
        _info("later", INPUT, "bare", signed=True),
    ]
    machine = _Machine(monkeypatch, closure)
    machine.unvouched = {"plugin"}
    assert await machine.publish_inputs("over", "plugin", "good") == _written("good")
    assert await machine.publish_inputs("later") == [], "a reference that an earlier build left out"
    other = _Machine(monkeypatch, closure, there={"bare"})
    assert await other.publish_inputs("user") == _written("user"), "a cache has the unsigned one already"


async def test_each_input_goes_after_its_references(monkeypatch: pytest.MonkeyPatch) -> None:
    """A path that was registered again comes after what refers to it."""
    machine = _Machine(monkeypatch, [INPUTS[2], INPUTS[0]])
    assert await machine.publish_inputs("rust") == _written("libc", "rust")


async def test_the_next_build_writes_the_inputs_that_the_time_did_not_reach(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, INPUTS)
    monkeypatch.setattr(large_results, "INPUTS_LIMIT_SECONDS", 0.2)

    async def slow(name: str) -> None:
        if name == "rust":
            await anyio.sleep_forever()

    machine.cache.slow = slow
    with anyio.fail_after(5):
        assert await machine.publish_inputs("rust") == _written("libc")
    assert "it took too long" in machine.said[-1]
    machine.cache.slow = None
    assert await machine.publish_inputs("rust") == [], "each build would wait for a bucket that is slow"
    monkeypatch.setattr(machine.results, "_inputs_closed_until", 0.0)
    assert await machine.publish_inputs("rust") == _written("rust")


async def test_no_input_goes_while_a_cache_does_not_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, INPUTS, there={"libc"})
    machine.unanswered = {"cache.example": "503"}
    assert await machine.publish_inputs("rust") == []
    assert "cache.example: 503" in machine.said[-1]
    machine.unanswered = {}
    monkeypatch.setattr(machine.results, "_inputs_closed_until", 0.0)
    assert await machine.publish_inputs("rust") == _written("rust"), "the failure settled nothing"


async def test_a_cache_that_is_down_does_not_matter_for_a_path_that_another_has(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    machine = _Machine(monkeypatch, INPUTS, there={"libc", "rust"})
    machine.unanswered = {"cache.example": "503"}
    assert await machine.publish_inputs("rust") == []
    assert machine.said == []


async def test_inputs_that_fail_do_not_stop_a_large_result(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, [*INPUTS, _info("big", LARGE, signed=True)])

    async def refuse(name: str) -> None:
        if name == "rust":
            raise CacheFault("HTTP 403")

    machine.cache.slow = refuse
    assert await machine.publish_inputs("rust") == _written("libc")
    assert "HTTP 403" in machine.said[-1]
    await machine.publish("big")
    assert machine.cache.events[-1] == "narinfo big"


async def test_two_builds_that_end_together_write_an_input_once(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, INPUTS)
    machine.cache.slow = lambda _name: anyio.lowlevel.checkpoint()
    async with anyio.create_task_group() as tg:
        tg.start_soon(machine.publish_inputs, "rust")
        tg.start_soon(machine.publish_inputs, "rust")
    assert machine.cache.events == _written("libc", "rust")


async def test_inputs_stay_without_the_option_or_the_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    machine = _Machine(monkeypatch, INPUTS)
    machine.cache.is_open = False
    assert await machine.publish_inputs("rust") == []
    assert "could not open" in machine.said[-1]
    monkeypatch.setattr(machine.results, "_inputs_from", None)
    machine.cache.is_open = True
    assert await machine.publish_inputs("rust") == []
    assert machine.asked == 0


def _results(bucket: SignedBucket) -> PoolResultsStore:
    url = f"s3://cache/pool?region=us-east-1&addressing-style=path&endpoint={bucket.endpoint}"
    return ImpureCacheBucketSpec(url=url, publish_from=1).results().to_store(str(RESULTS))


async def test_the_cache_asks_again_for_the_role_of_a_young_machine(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    found = S3Bucket.resolve_credentials
    tries: list[int] = []

    def late(self: S3Bucket) -> Any:
        tries.append(1)
        return None if len(tries) < 4 else found(self)

    monkeypatch.setattr(S3Bucket, "resolve_credentials", late)
    monkeypatch.setattr(s3_binary_cache, "ROLE_INTERVAL", 0.01)
    async with signed_bucket(monkeypatch, tmp_path) as bucket:
        store = _results(bucket)
        async with store:
            assert store.opened
            assert store.writable
            assert set(bucket.objects) == {"pool/results/nix-cache-info"}


async def test_a_machine_without_a_role_starts_without_the_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(S3Bucket, "resolve_credentials", lambda _self: None)
    monkeypatch.setattr(s3_binary_cache, "ROLE_SECONDS", 0.05)
    monkeypatch.setattr(s3_binary_cache, "ROLE_INTERVAL", 0.01)
    async with signed_bucket(monkeypatch, tmp_path) as bucket:
        store = _results(bucket)
        async with store:
            assert not store.opened
            assert bucket.asked == []


@pytest.mark.parametrize("fault", ["silent", "refuses"])
async def test_one_failure_closes_the_cache_for_a_while(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    """Each question for a path waits for each cache of the machine."""
    monkeypatch.setattr(s3_binary_cache, "RESULTS_QUESTION_SECONDS", 0.3)
    async with signed_bucket(monkeypatch, tmp_path) as bucket:
        store = _results(bucket)
        store.opening.base = 0.2
        async with store:
            assert await store._get_file("none.narinfo") is None  # noqa: SLF001 -- what each question asks
            assert store.opened, "a path that is not there is no failure"
            bucket.instead = lambda _method, _key: (
                anyio.sleep_forever() if fault == "silent" else web.Response(status=403)
            )
            with anyio.fail_after(5), pytest.raises(CacheFault):
                await store._get_file("none.narinfo")  # noqa: SLF001 -- as above
            assert not store.opened
            bucket.instead = lambda _method, _key: None
            with anyio.fail_after(5):
                # The store opens itself after its cooldown, and nothing announces it.
                while not store.opened:
                    await anyio.sleep(0.02)


@pytest.mark.parametrize(
    ("interval", "part", "together"),
    [(0.0, True, True), (0.0, False, False), (0.001, True, False), (0.001, False, False)],
    ids=["parts", "whole objects", "parts with an interval", "whole objects with an interval"],
)
async def test_the_parts_of_one_object_overlap_only_without_an_interval(
    interval: float, part: bool, together: bool
) -> None:
    bucket = S3Bucket(
        "http://127.0.0.1/cache/", key="", region="r", profile=None, label="b", session=cast("Any", None),
        chunk_size=0, parts_in_flight=2, key_write_interval=interval,
    )  # fmt: skip
    second = anyio.Event()

    async def write() -> None:
        async with bucket.writing("one", part=part):
            second.set()

    async with anyio.create_task_group() as tg, bucket.writing("one", part=part):
        tg.start_soon(write)
        await anyio.wait_all_tasks_blocked()
        assert second.is_set() is together
