"""What a machine puts into the shared store of its pool after its builds, and what it leaves out. ``pynixd/pool_store_writer.py``.

The housekeeping and the catalog are real, with a PostgreSQL; the bucket is in memory.
"""

from __future__ import annotations

import contextlib
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.signature import Signature
from pynixd import housekeeping, large_results, pool_store_writer
from pynixd.config import ImpureCacheBucketSpec
from pynixd.exceptions import CacheFault
from pynixd.housekeeping import Housekeeping
from pynixd.large_results import POOL_STORE, RESULTS, LargeResults
from pynixd.pool_store_writer import PoolStoreWriter
from pynixd.psi import HousekeepingState
from pynixd.store import shared_pool
from pynixd.store.pool_keeper import PoolKeeper
from pynixd.store.s3_binary_cache import PoolResultsStore
from pynixd.store.shared_pool import Added, SharedPoolStore, narinfo_name
from pynixd.write_router import Signatures
from pynixd_store.store_path import StorePath
from tests._conftest.shared_pool import Catalog, Wire, closure, faults_at_rest, machine, store_path, use_seam

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Collection, Iterable, Mapping

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from tests._conftest.shared_pool import Held, LocalPaths, Request, Seam

pytestmark = pytest.mark.anyio

LIBC, TOOL, SOURCE, BIG, DEV = (
    store_path(number, name) for number, name in enumerate(("libc", "tool", "source", "big", "dev"), 1)
)
PATHS: Mapping[str, Iterable[str]] = {LIBC: (), TOOL: (LIBC,), SOURCE: (), BIG: (TOOL, LIBC), DEV: ()}
SMALL = frozenset({LIBC, TOOL, DEV})
LARGE = 1000


class _Local:
    """The store of the machine: each path is signed but those of *unsigned*; those of *built* were built here."""

    def __init__(self, infos: list[ValidPathInfo], source: LocalPaths) -> None:
        self.infos = {info.path: info for info in infos}
        self.source = source
        self.unvouched: set[str] = set()
        self.reading: Any = None
        """Runs before the end of each NAR, or before its first byte (:attr:`reads_first`)."""
        self.reads_first = False
        self.db = SimpleNamespace(held_by=SimpleNamespace(held=self._held))
        self.engine = SimpleNamespace(prepare_registrations=self._registrations)

    async def _held(self, _kinds: object, paths: list[str]) -> set[str]:
        return self.unvouched & set(paths)

    async def _registrations(self, infos: list[ValidPathInfo]) -> list[Any]:
        return [await self.source.registration(info) for info in infos]

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None:
        return self.infos.get(path)

    async def query_valid_paths(self, paths: Collection[StorePath]) -> set[StorePath]:
        return set(paths) & self.infos.keys()

    async def query_closure_with_info(self, paths: Collection[StorePath]) -> list[ValidPathInfo]:
        found, todo = set(paths), list(paths)
        while todo:
            new = self.infos[todo.pop()].info.references - found
            found |= new
            todo.extend(new)
        return [info for path, info in self.infos.items() if path in found]

    async def read_nar(self, path: StorePath, _size: int) -> AsyncGenerator[bytes]:
        body = self.source.nars[str(path)]
        if self.reading is not None and self.reads_first:
            await self.reading(str(path))
        yield body[:8]
        if self.reading is not None and not self.reads_first:
            await self.reading(str(path))
        # Two more: the read that waited ends, and only the next one can say no.
        yield body[8:16]
        yield body[16:]


class _Roots:
    def __init__(self) -> None:
        self.closed = anyio.Event()

    async def add_many(self, _paths: Iterable[StorePath]) -> bool:
        return True

    async def close(self) -> None:
        self.closed.set()


class _Machine:
    """A machine of the pool, with an empty bucket."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conninfo: str,
        infos: list[ValidPathInfo],
        source: LocalPaths,
        *,
        inputs_from: int | None = LARGE,
    ) -> None:
        self.local = _Local(infos, source)
        self.conninfo = conninfo
        self.objects: dict[str, Held] = {}
        self.public: set[str] = set()
        self.pool: dict[str, str] = {}
        """What the store has, with the hash of its NAR."""
        self.results: set[str] = set()
        """What `results/` has, as it is here."""
        self.silent: set[str] = set()
        self.connected = 0
        self.asked: list[str] = []
        self.asking: Callable[[], Awaitable[None]] | None = None
        """Runs before each answer of the caches."""
        self.roots: list[_Roots] = []
        cache = object.__new__(PoolResultsStore)
        cache._opened = True  # noqa: SLF001 -- a cache with no bucket
        self.cache = cache
        queue = SimpleNamespace(ask_every_cache=self._ask)
        ctx: Any = SimpleNamespace(
            stores={POOL_STORE: cache},
            started=lambda _store: True,
            scheduler=SimpleNamespace(substitution_queue=queue),
            local_store=self.local,
        )

        async def signatures(_info: object, _overrides: object) -> Signatures:
            return Signatures.TRUSTED

        monkeypatch.setattr(pool_store_writer, "write_router", lambda _local: SimpleNamespace(signatures=signatures))
        catalog = {"host": "db", "database": "d", "user": "u", "capacity": "1GB"}
        bucket = ImpureCacheBucketSpec.model_validate(
            {"url": "s3://b/p", "publish_from": LARGE, "inputs_from": inputs_from, "catalog": catalog}
        )
        assert bucket.catalog is not None
        local: Any = self.local
        self.writer = PoolStoreWriter(ctx, local, bucket, bucket.catalog)
        self.work = Housekeeping(LargeResults(ctx, LARGE, inputs_from), self._temp_roots, self.writer)
        self.use()

    def use(self, seam: Seam | None = None, *, claim_seconds: int = 900) -> None:
        async def ask() -> str:
            self.connected += 1
            return self.conninfo

        store = SharedPoolStore(
            Catalog(ask, claim_seconds=claim_seconds),
            Wire(self.objects),
            label="pool",
            compression="none",
            ask_again=0.05,
            building=lambda: self.writer._stopped,  # noqa: SLF001 -- what `_open` gives it
        )
        if seam is not None:
            use_seam(store, self.objects, seam)
        self.writer._keeper = PoolKeeper(store, capacity=10**9, keep_seconds=3 * 86400)  # noqa: SLF001 -- in place of S3

    def _temp_roots(self) -> Any:
        self.roots.append(_Roots())
        return self.roots[-1]

    async def _ask(self, hash_part: str) -> tuple[list[Any], dict[str, str]]:
        path = next(path for path in self.local.infos if path.hash_part() == hash_part)
        name = str(path)
        self.asked.append(name)
        if self.asking is not None:
            await self.asking()
        found: list[tuple[str, str | None]] = []
        if name in self.public:
            found.append(("cache", None))
        if name in self.pool:
            found.append((POOL_STORE, self.pool[name]))
        if name in self.results:
            found.append((RESULTS, None))
        if narinfo_name(name) in self.objects:
            found.append((POOL_STORE, None))
        info = self.local.infos[path]
        answers = [
            (
                SimpleNamespace(store_id=store_id, trusted=store_id != "cache"),
                None,
                SimpleNamespace(
                    path=path,
                    valid_path_info=SimpleNamespace(info=SimpleNamespace(nar_hash=digest or info.info.nar_hash)),
                ),
            )
            for store_id, digest in found
        ]
        return answers, {"cache": "no answer"} if name in self.silent else {}

    async def build(
        self, outputs: Collection[str] = (), inputs: Collection[str] = (), used: Collection[str] = ()
    ) -> None:
        self.work.build_began()
        await self.work.note(*({StorePath(path) for path in paths} for paths in (outputs, inputs, used)))
        self.work.build_ended()

    async def done(self) -> str:
        with anyio.fail_after(20):
            for roots in self.roots:
                await roots.closed.wait()
        assert self.work.state is None
        return self.work.said

    def there(self) -> set[str]:
        return {path for path in PATHS if narinfo_name(path) in self.objects}

    async def check(self) -> None:
        """Consistent with no sweep: nothing here leaves a claim."""
        async with machine(self.conninfo, self.objects) as store:
            assert await faults_at_rest(store, self.objects) == []


@pytest.fixture
async def rented(monkeypatch: pytest.MonkeyPatch, postgres_conninfo: str) -> AsyncIterator[_Machine]:
    monkeypatch.setattr(housekeeping, "START_SECONDS", 0.02)
    yield await _machine(monkeypatch, postgres_conninfo)


async def _machine(monkeypatch: pytest.MonkeyPatch, conninfo: str, *, inputs_from: int | None = LARGE) -> _Machine:
    infos, source = await closure(PATHS, large=PATHS.keys() - SMALL, padding=LARGE)
    signed = [_with(info, sigs={Signature(name="key", signature="eA==")}) for info in infos]
    assert {str(info.path) for info in signed if info.info.nar_size >= LARGE} == PATHS.keys() - SMALL
    one = _Machine(monkeypatch, conninfo, signed, source, inputs_from=inputs_from)
    one.public |= SMALL
    return one


def _with(info: ValidPathInfo, **changes: object) -> ValidPathInfo:
    return info.model_copy(update={"info": info.info.model_copy(update=changes)})


def _unsigned(one: _Machine, path: str, **changes: object) -> None:
    key = StorePath(path)
    one.local.infos[key] = _with(one.local.infos[key], sigs=set(), ca=ContentAddress(value=""), **changes)


@contextlib.asynccontextmanager
async def _running(one: _Machine) -> AsyncIterator[None]:
    async with anyio.create_task_group() as group:
        group.start_soon(one.work.run)
        yield
        group.cancel_scope.cancel()


async def test_a_result_goes_in_with_all_that_it_refers_to(rented: _Machine) -> None:
    """Also what a public cache has: the store needs no other cache to be of use."""
    async with _running(rented):
        await rented.build([BIG, DEV], [SOURCE])
        assert rented.work.state is HousekeepingState.WORKING
        said = await rented.done()
    assert rented.there() == {LIBC, TOOL, BIG, DEV, SOURCE}
    assert "put 5 paths" in said
    assert rented.connected == 1, "one round for all"
    await rented.check()


async def test_it_says_what_it_finished_for_a_machine_that_is_gone(rented: _Machine) -> None:
    async with machine(rented.conninfo, rented.objects, claim_seconds=0) as gone:
        await gone.catalog.claim(SOURCE, "ab-x.nar", "none")
    rented.use(claim_seconds=0)
    async with _running(rented):
        await rented.build([BIG])
        said = await rented.done()
    assert "cleaned up 1 unfinished" in said
    await rented.check()


async def test_the_next_build_asks_the_bucket_alone(rented: _Machine) -> None:
    async with _running(rented):
        for _ in range(3):
            await rented.build([BIG], [SOURCE])
            await rented.done()
    assert rented.connected == 1


async def test_an_input_that_a_public_cache_has_is_no_root(rented: _Machine) -> None:
    rented.public.add(SOURCE)
    async with _running(rented):
        for _ in range(2):
            await rented.build([DEV], [SOURCE])
            await rented.done()
    assert rented.there() == set()
    assert rented.connected == 0
    assert rented.asked.count(SOURCE) == 1, "it asks once"


@pytest.mark.parametrize("known", [True, False])
async def test_a_cache_that_does_not_answer_costs_only_the_inputs(rented: _Machine, *, known: bool) -> None:
    rented.silent.add(SOURCE)
    if known:
        rented.pool[SOURCE] = str(rented.local.infos[StorePath(SOURCE)].info.nar_hash)
    async with _running(rented):
        await rented.build([BIG], [SOURCE])
        said = await rented.done()
        assert (SOURCE in rented.there()) is known
        assert ("did not say" in said) is not known
        assert BIG in rented.there()
        rented.silent.clear()
        await rented.build([DEV], [SOURCE])
        await rented.done()
    assert SOURCE in rented.there()


async def test_what_was_used_only_counts_when_the_pool_has_it(rented: _Machine) -> None:
    async with _running(rented):
        await rented.build(used=[BIG, SOURCE])
        await rented.done()
        assert rented.there() == set()
        rented.pool[BIG] = str(rented.local.infos[StorePath(BIG)].info.nar_hash)
        await rented.build(used=[BIG, SOURCE])
        await rented.done()
    assert rented.there() == {LIBC, TOOL, BIG}


async def test_inputs_need_inputs_from(monkeypatch: pytest.MonkeyPatch, postgres_conninfo: str) -> None:
    monkeypatch.setattr(housekeeping, "START_SECONDS", 0.02)
    one = await _machine(monkeypatch, postgres_conninfo, inputs_from=None)
    async with _running(one):
        await one.build([DEV], [SOURCE])
        await one.done()
        assert one.there() == set()
        one.pool[SOURCE] = str(one.local.infos[StorePath(SOURCE)].info.nar_hash)
        await one.build([DEV], [SOURCE])
        await one.done()
    assert one.there() == {SOURCE}


async def test_an_input_that_never_came_is_no_fault(rented: _Machine) -> None:
    async with _running(rented):
        await rented.build([BIG], used=[store_path(99, "gone")])
        said = await rented.done()
    assert "not" not in said
    assert BIG in rented.there()


@pytest.mark.parametrize("path", [LIBC, BIG])
async def test_a_path_that_nobody_vouches_for_keeps_its_root_out(rented: _Machine, path: str) -> None:
    """The other machines take each path without a signature. A public cache having the name is no reason."""
    _unsigned(rented, path)
    async with _running(rented):
        await rented.build([BIG], [SOURCE])
        said = await rented.done()
    assert rented.there() == {SOURCE}
    assert f"nobody vouches for {path[11:]}" in said


async def test_what_was_built_here_needs_no_signature(rented: _Machine) -> None:
    _unsigned(rented, BIG, ultimate=True)
    async with _running(rented):
        await rented.build([BIG])
        await rented.done()
    assert BIG in rented.there()


async def test_what_a_plugin_of_a_rule_made_stays_out(rented: _Machine) -> None:
    _unsigned(rented, BIG, ultimate=True)
    rented.local.unvouched.add(BIG)
    async with _running(rented):
        await rented.build([BIG])
        said = await rented.done()
    assert rented.there() == set()
    assert f"nobody vouches for {BIG[11:]}" in said


@pytest.mark.parametrize("same", [True, False])
async def test_a_path_as_the_pool_has_it_needs_no_signature(rented: _Machine, *, same: bool) -> None:
    """That the pool has the name says nothing: a client can have sent the copy that is here."""
    _unsigned(rented, SOURCE)
    of = SOURCE if same else LIBC
    rented.pool[SOURCE] = str(rented.local.infos[StorePath(of)].info.nar_hash)
    async with _running(rented):
        await rented.build([DEV], [SOURCE])
        await rented.done()
    assert rented.there() == ({SOURCE} if same else set())


@pytest.mark.parametrize("signed", [True, False])
async def test_that_results_has_a_path_vouches_for_nothing(rented: _Machine, *, signed: bool) -> None:
    """`results/` takes a result with an input that a client sent without a signature. Nor is it a public cache."""
    if not signed:
        _unsigned(rented, SOURCE)
    rented.results.add(SOURCE)
    async with _running(rented):
        await rented.build([DEV], [SOURCE])
        said = await rented.done()
        assert ("nobody vouches" in said) is not signed
        await rented.build([DEV], [SOURCE])
        assert "nobody vouches" not in await rented.done(), "it is said once"
    assert rented.there() == ({SOURCE} if signed else set())


async def test_a_build_that_begins_just_before_the_limit_keeps_the_notes(
    rented: _Machine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The controller counts its limit from the end of that build."""
    monkeypatch.setattr(shared_pool, "UPLOADS_AT_ONCE", 1)
    reached, limit, limit_over, go_on = anyio.Event(), anyio.Event(), anyio.Event(), anyio.Event()

    async def slow(path: str) -> None:
        if path == LIBC and not reached.is_set():
            reached.set()
            await go_on.wait()

    async def wait_for_limit(_seconds: float) -> None:
        if limit_over.is_set():
            await anyio.sleep_forever()
        await limit.wait()
        limit_over.set()

    rented.writer.wait_for_limit = wait_for_limit
    rented.local.reading = slow
    async with _running(rented):
        await rented.build([BIG])
        with anyio.fail_after(10):
            await reached.wait()
        rented.work.build_began()
        limit.set()
        with anyio.fail_after(10):
            await limit_over.wait()
        go_on.set()
        assert rented.work.state is HousekeepingState.WORKING
        rented.work.build_ended()
        said = await rented.done()
    assert rented.there() == {LIBC, TOOL, BIG}
    assert "too long" not in said


async def test_a_collection_that_a_build_stopped_goes_on_after_it(rented: _Machine) -> None:
    """By then nothing is due that the bucket could tell of."""
    stops = 1

    async def seam(step: str, _name: str, request: Request) -> Any:
        nonlocal stops
        answer = await request()
        if step == "listing" and stops:
            stops -= 1
            rented.work.build_began()
            rented.work.build_ended()
        return answer

    rented.use(seam)
    async with _running(rented):
        await rented.build([BIG])
        await rented.done()
        assert rented.connected == 2
        assert "last-listing" in rented.objects
        await rented.build([BIG])
        await rented.done()
    assert rented.connected == 2, "once is enough"


async def test_a_failed_upload_says_one_reason(rented: _Machine) -> None:
    async def seam(step: str, _name: str, request: Request) -> Any:
        if step == "upload":
            raise CacheFault("HTTP 403")
        return await request()

    rented.use(seam)
    async with _running(rented):
        await rented.build([BIG])
        assert await rented.done() == "not all went into the store of the pool: HTTP 403"


async def test_a_build_stops_the_round_and_the_next_one_goes_on(
    rented: _Machine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Also when the build has ended before the round looks again."""
    monkeypatch.setattr(shared_pool, "UPLOADS_AT_ONCE", 1)
    reached, go_on = anyio.Event(), anyio.Event()

    async def reading(path: str) -> None:
        if path == LIBC and not go_on.is_set():
            reached.set()
            await go_on.wait()

    rented.local.reading = reading
    async with _running(rented):
        await rented.build([BIG])
        with anyio.fail_after(10):
            await reached.wait()
        rented.work.build_began()
        rented.work.build_ended()
        go_on.set()
        said = await rented.done()
    assert rented.there() == {LIBC, TOOL, BIG}
    assert rented.connected == 2
    assert said.count("put") == 2
    await rented.check()


async def test_a_build_that_begins_while_the_round_asks_the_caches_stops_it_too(rented: _Machine) -> None:
    reached, go_on = anyio.Event(), anyio.Event()

    async def asking() -> None:
        reached.set()
        await go_on.wait()

    rented.asking = asking
    async with _running(rented):
        await rented.build([DEV], [SOURCE])
        with anyio.fail_after(10):
            await reached.wait()
        rented.work.build_began()
        go_on.set()
        await anyio.sleep(0.5)
        assert rented.there() == set(), "it uploads beside the build"
        assert rented.work.state is HousekeepingState.WORKING
        rented.work.build_ended()
        await rented.done()
    assert rented.there() == {SOURCE}


async def test_the_limit_of_the_controller_stops_a_round(rented: _Machine, monkeypatch: pytest.MonkeyPatch) -> None:
    """It ends the path that it is at, and gives the claims of the others back."""
    monkeypatch.setattr(shared_pool, "UPLOADS_AT_ONCE", 1)
    rented.work.limit_seconds = 0.4

    async def slow(path: str) -> None:
        if path == LIBC:
            await anyio.sleep(0.6)

    rented.local.reading = slow
    async with _running(rented):
        await rented.build([BIG])
        said = await rented.done()
    assert rented.there() < {LIBC, TOOL, BIG}
    assert "it took too long" in said
    await rented.check()


async def test_a_machine_that_ends_takes_results_alone(rented: _Machine) -> None:
    reached = anyio.Event()

    async def reading(path: str) -> None:
        if path == SOURCE:
            reached.set()
            await anyio.sleep(0.2)

    rented.local.reading = reading
    async with _running(rented):
        await rented.build([DEV], [SOURCE])
        with anyio.fail_after(10):
            await reached.wait()
        # A build that still runs stops nothing any more.
        rented.work.build_began()
        rented.work.machine_ends()
        await rented.work.note({StorePath(BIG)}, {StorePath(SOURCE)})
        await rented.done()
    assert rented.there() == {LIBC, TOOL, BIG}, "the input stopped at its next read"
    await rented.check()


async def test_a_new_result_on_a_machine_that_ends_goes_before_the_tidying(rented: _Machine) -> None:
    """A build that begins there stops nothing, and an input is not even claimed."""
    steps: list[tuple[str, str]] = []
    reached, go_on = anyio.Event(), anyio.Event()

    async def seam(step: str, name: str, request: Request) -> Any:
        steps.append((step, name))
        if step == "register" and name == BIG:
            reached.set()
            await go_on.wait()
        return await request()

    rented.use(seam)
    async with _running(rented):
        await rented.build([BIG])
        with anyio.fail_after(10):
            await reached.wait()
        rented.work.machine_ends()
        rented.work.build_began()
        assert not rented.writer._stopped  # noqa: SLF001 -- the build of a machine that ends waits for nobody
        await rented.work.note({StorePath(DEV), StorePath(SOURCE)}, {StorePath(TOOL)})
        go_on.set()
        await rented.done()
    assert rented.there() == {LIBC, TOOL, BIG, DEV, SOURCE}
    assert steps.index(("register", SOURCE)) < steps.index(("listing", ""))


async def test_an_ending_machine_claims_no_input(rented: _Machine) -> None:
    rented.work.machine_ends()
    async with _running(rented):
        rented.pool[SOURCE] = str(rented.local.infos[StorePath(SOURCE)].info.nar_hash)
        await rented.build([DEV], [SOURCE], [SOURCE])
        assert await rented.done() == ""
    assert rented.connected == 0


async def test_a_failed_add_pauses_and_a_failed_tidying_does_not(rented: _Machine) -> None:
    fails = "listing"

    async def seam(step: str, _name: str, request: Request) -> Any:
        if step == fails:
            raise CacheFault("no permission")
        return await request()

    rented.use(seam)
    async with _running(rented):
        await rented.build([DEV], [SOURCE])
        assert "was not tidied: no permission" in await rented.done()
        assert SOURCE in rented.there()
        fails = "upload"
        await rented.build([BIG])
        assert "not all went into the store of the pool: no permission" in await rented.done()
        fails = ""
        await rented.build([BIG])
        assert "less than 10 minutes before" in await rented.done()
        assert BIG not in rented.there()
        rented.writer._closed_until = 0.0  # noqa: SLF001 -- ten minutes later
        await rented.build([BIG])
        await rented.done()
    assert BIG in rented.there()
    await rented.check()


@pytest.mark.parametrize("first", [True, False], ids=["no byte", "some bytes"])
async def test_a_nar_that_stands_still_ends_the_round(
    rented: _Machine, monkeypatch: pytest.MonkeyPatch, *, first: bool
) -> None:
    monkeypatch.setattr(pool_store_writer, "STALL_SECONDS", 0.1)
    monkeypatch.setattr(large_results, "STALL_SECONDS", 0.1)
    rented.local.reading = lambda _path: anyio.sleep_forever()
    rented.local.reads_first = first
    async with _running(rented):
        await rented.build([BIG])
        assert "it took too long" in await rented.done()
    assert rented.there() == set()
    await rented.check()


async def test_a_bucket_that_is_not_open_wakes_nobody(rented: _Machine) -> None:
    rented.cache._opened = False  # noqa: SLF001 -- a cache with no bucket
    async with _running(rented):
        await rented.build([BIG])
        assert "could not open it" in await rented.done()
        rented.cache._opened = True  # noqa: SLF001
        await rented.build([BIG])
        await rented.done()
    assert BIG in rented.there()
    assert rented.connected == 1


async def test_notes_have_a_bound(rented: _Machine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(housekeeping, "MOST_NOTES", 2)
    for _ in range(4):
        await rented.build([BIG])
    assert len(rented.roots) == 2


async def test_a_stop_of_pynixd_gives_the_roots_up(rented: _Machine) -> None:
    reached = anyio.Event()

    async def reading(_path: str) -> None:
        reached.set()
        await anyio.sleep_forever()

    rented.local.reading = reading
    async with _running(rented):
        await rented.build([BIG])
        with anyio.fail_after(10):
            await reached.wait()
    assert rented.roots[0].closed.is_set()
    assert rented.work.state is None


async def test_the_other_outputs_of_a_build_are_used_with_it(postgres_conninfo: str) -> None:
    """A machine that lacks one of them builds all."""
    infos, source = await closure({BIG: (), DEV: (), TOOL: ()})
    made = [_with(info, deriver=StorePath(store_path(50, "one.drv"))) for info in infos[:2]]
    other = _with(infos[2], deriver=StorePath(store_path(51, "two.drv")))
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        await store.add([*made, other], source, Added())
        async with store.catalog._session() as session:  # noqa: SLF001 -- the test sets the times
            await session.execute("UPDATE PynixdPathAccess SET lastReferencedAt = 1")
        await store.catalog.touch([BIG])
        async with store.catalog._session() as session:  # noqa: SLF001
            rows = await session.fetchall(
                "SELECT p.path FROM PynixdPathAccess a JOIN ValidPaths p ON p.id = a.pathId WHERE a.lastReferencedAt > 1"
            )
    assert {str(path) for (path,) in rows} == {BIG, DEV}
