"""The age rule with a cold tier: a path leaves once its closure is in the bucket. nixidae/nixidae#1417.

The lab is `test_gc_max_age`'s, whose dry-run names `stale`, `parent` and `child` with no cold tier:
that is the control of every plan here. Stock `nix copy --from` the bucket is the oracle that a
deleted path comes back.
"""

from __future__ import annotations

import json
from contextlib import aclosing, asynccontextmanager
from typing import TYPE_CHECKING

import anyio
import botocore.session
import pytest
from botocore.credentials import Credentials

from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.is_valid_path import IsValidPathRequest
from nix_daemon_protocol.logs import LogNext
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server, cold_tier, gc as gc_module, metrics
from pynixd.cold_tier import ColdTier, ColdUploader
from pynixd.config import LocalBinaryCacheSpec, S3BinaryCacheSpec
from pynixd.connection import Connection
from pynixd.daemon_extensions import PynixdGCAction
from pynixd.exceptions import BackendError, CacheFault, NarGone
from pynixd.gc import Collector
from pynixd.store import S3BinaryCacheStore, Store, local_store_for
from pynixd.unix_socket import open_unix_connection
from pynixd.unvouched import UnvouchedPaths
from pynixd.wire import UnixNixReader, UnixNixWriter
from pynixd_store.gc import GarbagePlanner
from pynixd_store.gc_sql import Bound, SqlPlan
from pynixd_store.signing import SecretKey
from tests._conftest.client_options import set_options
from tests._conftest.nix_config import for_test_store
from tests._conftest.s3_bucket import s3_bucket
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional.test_gc_max_age import MAX_AGE, STALE_AGE, _backdate, _freeze_tracker, _Lab, _lab, _valid

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd.nix_config import NixConfig
    from pynixd_store.gc import DeleteOrder


async def _nix(*args: str, stdin: bytes | None = None) -> str:
    _rc, stdout, _stderr, _both = await run_subproc([str(NIX_BIN), *args], verbose=False, stdin=stdin)
    return stdout.strip()


async def _key(tmp_path: Path) -> str:
    """The cold tier's signing key at `cold.sec`; answers its public half."""
    key = tmp_path / "cold.sec"
    if not key.exists():  # noqa: ASYNC240 -- test setup
        key.write_text(await _nix("key", "generate-secret", "--key-name", "cold-test"))  # noqa: ASYNC240 -- test setup
    return await _nix("key", "convert-secret-to-public", stdin=key.read_bytes())  # noqa: ASYNC240 -- test setup


@asynccontextmanager
async def _pynixd(
    lab: _Lab,
    tmp_path: Path,
    endpoint: str,
    target: float | None = None,
    nix_config: NixConfig | None = None,
    verify: bool = True,
    workers: int = 0,
    watermark: float | None = None,
    poll: float = 60.0,
) -> AsyncIterator[tuple[Server, ColdTier]]:
    """A pynixd over the lab and a bucket. With no *workers* nothing uploads unless the test does."""
    await _key(tmp_path)
    async with _server(lab, tmp_path, endpoint, target, nix_config, verify, workers, watermark, poll) as server:
        tier = ColdTier.of(server.ctx)
        assert tier is not None
        yield server, tier


@asynccontextmanager
async def _server(
    lab: _Lab,
    tmp_path: Path,
    endpoint: str,
    target: float | None = None,
    nix_config: NixConfig | None = None,
    verify: bool = True,
    workers: int = 0,
    watermark: float | None = None,
    poll: float = 60.0,
) -> AsyncIterator[Server]:
    """:func:`_pynixd`'s server. The cold store's start fails while `cold.sec` is not there."""
    key = tmp_path / "cold.sec"
    spec = make_test_spec(
        store_id="local",
        store_path=lab.store_path,
        nix_config=nix_config,
        no_probe=True,
        postgres=None,
        gc_max_age=MAX_AGE,
        gc_target_usage=target,
        gc_allow_execute=True,
    )
    cold = S3BinaryCacheSpec(
        bucket="cache", endpoint=endpoint, region="us-east-1", secret_key=key, gc_cold=True, gc_cold_verify=verify
    )
    stores: dict[StoreId, Store] = {StoreId("local"): local_store_for(spec), StoreId("cold"): cold.to_store("cold")}
    async with Server(
        stores=stores,
        unix_path=_socket(tmp_path),
        ssh_port=None,
        http_port=None,
        gc_cold_workers=workers,
        gc_high_watermark=watermark,
        gc_poll_interval=poll,
    ) as server:
        _freeze_tracker(server)
        scheduler = server.ctx.scheduler
        assert scheduler is not None
        assert scheduler.stores_opened is not None
        await scheduler.stores_opened.wait()
        await _backdate(lab.store_path, {lab.stale, lab.parent, lab.child, lab.rooted}, STALE_AGE)
        await _backdate(lab.store_path, {lab.fresh}, 0)
        yield server


async def _start_the_cold_store_again(server: Server, tmp_path: Path) -> ColdTier:
    """Give the cold store its key, and wait until it serves."""
    await _key(tmp_path)
    # The server's own retry can start the store as soon as the key is there.
    if (failed := server.ctx.failed_starts.get(StoreId("cold"))) is not None:
        failed.again()
    with anyio.fail_after(30):
        while server.ctx.stores.get(StoreId("cold")) is None:  # noqa: ASYNC110 -- no event says a store came
            await anyio.sleep(0.01)
    tier = ColdTier.of(server.ctx)
    assert tier is not None
    return tier


def _socket(tmp_path: Path) -> Path:
    return tmp_path / "pynixd.sock"


@asynccontextmanager
async def _uploading(tier: ColdTier, workers: int = 4) -> AsyncIterator[ColdUploader]:
    """An uploader over *tier*, run by the test rather than the server."""
    uploader = ColdUploader(tier, workers=workers, poll=3600)
    async with anyio.create_task_group() as tg:
        tg.start_soon(uploader.run)
        yield uploader
        tg.cancel_scope.cancel()


async def _cover(uploader: ColdUploader, paths: set[str]) -> None:
    """Urge *paths* and wait until none is left to cover."""
    pending = await uploader.urge(paths)
    with anyio.fail_after(60):
        while uploader.queue.pending(pending) and not uploader.stopped:
            await uploader.progress()


@asynccontextmanager
async def _client(tmp_path: Path) -> AsyncIterator[Connection]:
    link = await open_unix_connection(_socket(tmp_path))
    conn = Connection(UnixNixReader(link, identifier="t"), UnixNixWriter(link, identifier="t"), "t")
    await conn.connect()
    try:
        yield conn
    finally:
        await conn.close()


async def _plan(server: Server) -> set[str]:
    return {str(path) for path in (await Collector(server.ctx).run(PynixdGCAction.DRY_RUN)).store_paths}


async def test_a_path_goes_only_with_its_closure_in_the_bucket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint) as (server, tier):
            assert await _plan(server) == set()
            # `child` alone is up, but `parent` names it and stays, so `child` stays too.
            await tier.upload_closure({StorePath(lab.child)})
            assert await _plan(server) == set()
            await tier.upload_closure({StorePath(lab.parent)})
            assert await _plan(server) == {lab.parent, lab.child}
            await tier.upload_closure({StorePath(lab.stale)})
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
        assert {str(path) for path in deleted.store_paths} == {lab.stale, lab.parent, lab.child}
        assert await _valid(lab.store_path) == {lab.fresh, lab.rooted}
        public = await _nix("key", "convert-secret-to-public", stdin=(tmp_path / "cold.sec").read_bytes())
        restored = tmp_path / "restored"
        source = f"s3://cache?endpoint={bucket.endpoint}&region=us-east-1"
        trusted = ["--option", "require-sigs", "true", "--option", "trusted-public-keys", public]
        await _nix("copy", *trusted, "--from", source, "--to", str(restored), lab.parent)
        assert await _valid(restored) == {lab.parent, lab.child}


@pytest.mark.parametrize("workers", [0, 2], ids=["closure", "uploader"])
async def test_what_a_build_outside_the_sandbox_made_goes_up_without_a_signature(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, workers: int
) -> None:
    """`child` is the output of a pool with `allow_no_chroot`, and the ordinary `parent` refers to it. Both ways up: a
    closure at once, and the uploader's stages. nixidae/nixidae#2360."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint) as (server, tier):
            assert server.ctx.scheduler is not None
            await UnvouchedPaths(server.ctx.local_store).add([StorePath(lab.child)])
            assert await _plan(server) == set(), "the note covers no path: nothing may be deleted for it"
            if workers:
                async with _uploading(tier, workers) as uploader:
                    await _cover(uploader, {lab.parent, lab.child})
            else:
                await tier.upload_closure({StorePath(lab.parent)})
            assert await _plan(server) >= {lab.parent, lab.child}
        source = f"s3://cache?endpoint={bucket.endpoint}&region=us-east-1"
        infos = json.loads(await _nix("path-info", "--json", "--store", source, lab.parent, lab.child))
    signed = {path: bool(infos[path].get("signatures")) for path in (lab.parent, lab.child)}
    assert signed == {lab.parent: True, lab.child: False}


async def test_over_the_target_it_stops_short_of_what_the_bucket_lacks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A target no disk meets: the covered `stale` goes, and every dead path the bucket lacks stays.

    Pressure lifts the age (`plan`), so `fresh` is dead enough to go, and stays only for being uncovered.
    """
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, target=1e-9) as (server, tier):
            await tier.upload_closure({StorePath(lab.stale)})
            before = metrics.GC_STOPPED_SHORT._value.get()
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
            counted = metrics.GC_STOPPED_SHORT._value.get() - before
    assert {str(path) for path in deleted.store_paths} == {lab.stale}
    assert counted == 1
    assert await _valid(lab.store_path) == {lab.parent, lab.child, lab.fresh, lab.rooted}
    # One pass deleted, so its summary is in the response once: the stop line must not repeat the pass's lines.
    texts = [message.text for message in deleted.logs.messages if isinstance(message, LogNext)]
    assert sum(text.endswith("bytes freed") for text in texts) == 1
    assert texts[-1].endswith("stopping short")
    assert "in use" not in texts[-1]


async def test_a_run_that_stops_short_counts_the_paths_a_client_holds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The bucket holds every dead path; a connected client named one, and that one alone stays."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with (
            _pynixd(lab, tmp_path, bucket.endpoint, target=1e-9) as (server, tier),
            _client(tmp_path) as client,
        ):
            await tier.upload_closure({StorePath(path) for path in (lab.stale, lab.parent, lab.fresh)})
            await client.call(IsValidPathRequest(path=StorePath(lab.stale)), raise_on_error=True)
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
    assert {str(path) for path in deleted.store_paths} == {lab.parent, lab.child, lab.fresh}
    texts = [message.text for message in deleted.logs.messages if isinstance(message, LogNext)]
    assert "but 1 unrooted paths are in use, and the cold tier" in texts[-1]


async def test_a_run_that_frees_nothing_does_not_blame_the_bucket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The bucket holds every path that may go, and the run ends for the disk: one byte to free, and usage stands still."""
    lab = await _lab(tmp_path)
    monkeypatch.setattr(gc_module, "_FRUITLESS_PASSES", 1)
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (51, 100))
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, target=0.5) as (server, tier):
            await tier.upload_closure({StorePath(lab.stale), StorePath(lab.parent)})
            before = metrics.GC_STOPPED_SHORT._value.get()
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
            counted = metrics.GC_STOPPED_SHORT._value.get() - before
    assert len(deleted.store_paths) == 1
    assert counted == 0
    texts = [message.text for message in deleted.logs.messages if isinstance(message, LogNext)]
    assert "did not fall in the last 1 passes" in texts[-1]


async def test_a_drive_waits_for_the_uploader_and_then_deletes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Over the watermark the server's loop drives at once. Its first pass finds nothing covered and frees nothing;
    the drive then puts the window first in the upload queue, waits, and its next pass deletes every dead path.

    Uploads wait for that first pass, so the drive must wait for them: no cooldown, no upload round.
    """
    lab = await _lab(tmp_path)
    dead = {lab.stale, lab.parent, lab.child, lab.fresh}
    deleted: set[str] = set()
    nothing_freed = anyio.Event()
    done = anyio.Event()
    run = Collector.run
    stage = S3BinaryCacheStore.stage

    async def spy(self: Collector, action: PynixdGCAction, *args: object, **kwargs: object) -> object:
        resp = await run(self, action, *args, **kwargs)  # type: ignore[arg-type]  # the spy passes them through
        if action == PynixdGCAction.EXECUTE:
            if not resp.store_paths:
                nothing_freed.set()
            deleted.update(str(path) for path in resp.store_paths)
            if dead <= deleted:
                done.set()
        return resp

    async def after_the_first_pass(self: S3BinaryCacheStore, local: Store, path: StorePath) -> object:
        await nothing_freed.wait()
        return await stage(self, local, path)

    monkeypatch.setattr(Collector, "run", spy)
    monkeypatch.setattr(S3BinaryCacheStore, "stage", after_the_first_pass)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, target=1e-9, workers=4, watermark=1e-9, poll=0.2):
            with anyio.fail_after(60):
                await done.wait()
    assert deleted == dead
    assert await _valid(lab.store_path) == {lab.rooted}


async def test_the_cold_window_names_what_the_pressed_pass_takes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No budget names nothing; a budget over the plan names all of it, and once it is up the pass takes it."""
    lab = await _lab(tmp_path)
    dead = {lab.stale, lab.parent, lab.child, lab.fresh}
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, target=1e-9) as (server, tier):
            assert (await Collector(server.ctx).cold_window(tier, 0)).uncovered == []
            window = (await Collector(server.ctx).cold_window(tier, 2**62)).uncovered
            assert set(window) == dead
            async with _uploading(tier) as uploader:
                await _cover(uploader, set(window))
            assert dead <= await tier.covered(dead | {lab.rooted})
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
    assert {str(path) for path in deleted.store_paths} == dead


async def test_the_cold_window_takes_the_referrers_a_covered_window_waits_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The budget reaches only `child`, already up; `parent` names it, so the window names `parent`.

    Without it a pass keeps both, and every later round finds its window covered and uploads nothing:
    sg1, 2026-11-25, 688 covered paths filled the budget while 101,940 planned paths stayed.
    """
    lab = await _lab(tmp_path)
    weighed = SqlPlan.weighed

    async def child_first(
        self: SqlPlan, *, order: DeleteOrder, now: int, bound: Bound | None, limit: int | None
    ) -> list[tuple[str, int, int]]:
        rows = await weighed(self, order=order, now=now, bound=bound, limit=limit)
        return sorted(rows, key=lambda row: row[0] != lab.child)

    monkeypatch.setattr(SqlPlan, "weighed", child_first)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, target=1e-9) as (server, tier):
            await tier.upload_closure({StorePath(lab.child)})
            assert (await Collector(server.ctx).cold_window(tier, 1)).uncovered == [lab.parent]


@pytest.mark.parametrize("signer", ["trusted-key", "own-key", "foreign-key"])
async def test_an_evicted_path_comes_back_through_pynixd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, signer: str
) -> None:
    """A client asks pynixd for a path its collector moved to the bucket: pynixd fetches the closure back.

    The bucket is the one substituter, and the store requires signatures. The cold key admits its own paths
    whether `trusted-public-keys` names it or not. The control: a bucket signed by a key the store no longer
    holds, and no client trusts, gives nothing back, so the path came from the bucket, signature checked.
    """
    lab = await _lab(tmp_path)
    keys = (await _key(tmp_path),) if signer == "trusted-key" else ()
    config = for_test_store(substituters=(), trusted_public_keys=keys, require_sigs=True)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, nix_config=config) as (server, tier):
            await tier.upload_closure({StorePath(lab.parent)})
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
            assert {lab.parent, lab.child} <= {str(path) for path in deleted.store_paths}
            assert not {lab.parent, lab.child} & await _valid(lab.store_path)
            if signer == "foreign-key":
                rotated = SecretKey.from_string(await _nix("key", "generate-secret", "--key-name", "cold-test"))
                monkeypatch.setattr(tier.cold, "_secret_key", rotated)
            async with _client(tmp_path) as conn:
                request = EnsurePathRequest(path=StorePath(lab.parent))
                if signer == "foreign-key":
                    with pytest.raises(BackendError, match="there is no substituter that can build it"):
                        await conn.call(request, raise_on_error=True)
                    return
                await conn.call(request, raise_on_error=True)
    assert {lab.parent, lab.child} <= await _valid(lab.store_path)


@pytest.mark.parametrize("names", ["substituters", "trusted-public-keys"])
async def test_a_client_with_its_own_list_still_gets_an_evicted_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, names: str
) -> None:
    """The bucket holds what the collector took from the local store, so it serves every client.

    A client's `substituters` replaces the daemon's list, and `extra-substituters` sends one too; its
    `trusted-public-keys` replaces the daemon's keys. Neither names the bucket or its key.
    """
    lab = await _lab(tmp_path)
    public = await _key(tmp_path)
    config = for_test_store(substituters=(), trusted_public_keys=(public,), require_sigs=True)
    empty = tmp_path / "empty-cache"
    empty.mkdir()  # noqa: ASYNC240 -- test setup
    secret = await _nix("key", "generate-secret", "--key-name", "other")
    other = await _nix("key", "convert-secret-to-public", stdin=secret.encode())
    overrides = {"substituters": f"file://{empty}", "trusted-public-keys": other}
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, nix_config=config) as (server, tier):
            await tier.upload_closure({StorePath(lab.parent)})
            await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
            assert not {lab.parent, lab.child} & await _valid(lab.store_path)
            async with _client(tmp_path) as conn:
                await conn.call(set_options(overrides={names: overrides[names]}), raise_on_error=True)
                await conn.call(EnsurePathRequest(path=StorePath(lab.parent)), raise_on_error=True)
    assert {lab.parent, lab.child} <= await _valid(lab.store_path)


async def test_a_path_gone_before_its_upload_skips_only_itself(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Another delete takes a queued path before its upload: the uploader goes on with the rest."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, target=1e-9) as (_server, tier):
            stage = tier.cold.stage

            async def racing(local: Store, path: StorePath) -> object:
                if str(path) == lab.stale:
                    await _nix("store", "delete", "--store", str(lab.store_path), lab.stale)
                return await stage(local, path)

            monkeypatch.setattr(tier.cold, "stage", racing)
            async with _uploading(tier) as uploader:
                await _cover(uploader, {lab.stale, lab.parent, lab.child, lab.fresh})
                assert lab.stale not in uploader.queue
            assert await tier.covered({lab.stale, lab.parent, lab.child, lab.fresh}) == {
                lab.parent,
                lab.child,
                lab.fresh,
            }


@pytest.mark.parametrize(
    "error",
    [
        BackendError("pynixd: the NAR of the path broke off: the store's files dump to 0 bytes"),
        # A bucket store's object for the path is gone. sg1, 2026-12-14: it ended central at every start.
        NarGone("file 'nar/x.nar.zst' does not exist in binary cache 'http://rgw/central/'"),
    ],
    ids=["files", "bucket-object"],
)
async def test_a_damaged_path_is_parked_and_the_uploader_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """A path whose files no longer match its path info (a hard reset left them zero-length), or whose bucket
    object is gone, fails its own upload, not the uploader: on sg1 each ended the daemon on every restart.
    nixidae/nixidae#1698."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, target=1e-9) as (_server, tier):
            stage = tier.cold.stage

            async def damaged(local: Store, path: StorePath) -> object:
                if str(path) == lab.fresh:
                    raise error
                return await stage(local, path)

            monkeypatch.setattr(tier.cold, "stage", damaged)
            async with _uploading(tier) as uploader:
                await _cover(uploader, {lab.stale, lab.parent, lab.child, lab.fresh})
                assert not uploader.stopped
            assert await tier.covered({lab.stale, lab.parent, lab.child, lab.fresh}) == {
                lab.stale,
                lab.parent,
                lab.child,
            }


async def test_the_uploader_retries_a_transient_fault(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The uploader the server starts: a NAR the bucket fails goes up on the next try."""
    lab = await _lab(tmp_path)
    faults: list[str] = []
    stage = S3BinaryCacheStore.stage

    async def flaky(self: S3BinaryCacheStore, local: Store, path: StorePath) -> object:
        if not faults:
            faults.append(str(path))
            raise CacheFault("failed by the test", status=503)
        return await stage(self, local, path)

    monkeypatch.setattr(S3BinaryCacheStore, "stage", flaky)
    dead = {lab.stale, lab.parent, lab.child}
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, workers=2) as (server, tier):
            uploader = server.cold_uploader
            assert uploader is not None
            await _cover(uploader, dead)
            assert len(faults) == 1
            assert dead <= await tier.covered(dead | {lab.rooted})


async def test_a_path_the_bucket_keeps_failing_holds_back_no_other(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One object R2 refused 106 times paused every path, so GC freed nothing (sg1; nixidae/nixidae#1823)."""
    lab = await _lab(tmp_path)
    faults: list[str] = []
    stage = S3BinaryCacheStore.stage

    async def refuses_stale(self: S3BinaryCacheStore, local: Store, path: StorePath) -> object:
        if str(path) == lab.stale:
            faults.append(str(path))
            raise CacheFault("Reduce your concurrent request rate for the same object", status=429)
        return await stage(self, local, path)

    monkeypatch.setattr(S3BinaryCacheStore, "stage", refuses_stale)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint) as (_server, tier), _uploading(tier, workers=2) as uploader:
            await uploader.urge({lab.stale})
            with anyio.fail_after(1):
                while not faults:
                    await uploader.progress()
            # The backoffs of `stale` are 1, 2 and 4 s by now: a shared pause outlasts this wait.
            with anyio.fail_after(3):
                await _cover(uploader, {lab.parent, lab.child})
            assert {lab.parent, lab.child} <= await tier.covered({lab.parent, lab.child})
            assert lab.stale in uploader.queue.pending({lab.stale})


async def test_a_narinfo_waits_for_its_references(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`child`'s NAR is held back while `parent`'s goes up: `parent` gets no narinfo and no record until then.

    Otherwise a client could fetch `parent` from the bucket and find no `child` to go with it.
    """
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint) as (_server, tier):
            stage = tier.cold.stage
            release = anyio.Event()

            async def hold_child(local: Store, path: StorePath) -> object:
                if str(path) == lab.child:
                    await release.wait()
                return await stage(local, path)

            monkeypatch.setattr(tier.cold, "stage", hold_child)
            async with _uploading(tier) as uploader:
                gated = anyio.Event()
                staged = uploader.queue.staged

                def spy(path: str, uncovered: set[str]) -> list[str]:
                    parked = staged(path, uncovered)
                    if path == lab.parent:
                        gated.set()
                    return parked

                monkeypatch.setattr(uploader.queue, "staged", spy)
                await uploader.urge({lab.parent})
                with anyio.fail_after(60):
                    await gated.wait()
                # Gated, not publishable: a worker would otherwise put its narinfo before `child`'s NAR is up.
                assert uploader.queue.depth()["gated"] == 1
                assert uploader.queue.depth()["publishable"] == 0
                s3 = botocore.session.get_session().create_client(
                    "s3", endpoint_url=bucket.endpoint, region_name="us-east-1"
                )
                narinfos = {
                    o["Key"] for o in s3.list_objects_v2(Bucket="cache").get("Contents", []) if ".narinfo" in o["Key"]
                }
                assert f"{StorePath(lab.parent).hash_part()}.narinfo" not in narinfos
                assert await tier.covered({lab.parent, lab.child}) == set()
                release.set()
                await _cover(uploader, {lab.parent})
            assert await tier.covered({lab.parent, lab.child}) == {lab.parent, lab.child}


async def test_a_restart_rebuilds_the_queue_from_the_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A new uploader queues every valid path the record does not cover, and only those."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint) as (_server, tier):
            await tier.upload_closure({StorePath(lab.child)})
            uploader = ColdUploader(tier, workers=1, poll=3600)
            assert await uploader.refill() > 0
            assert lab.child not in uploader.queue
            assert {lab.parent, lab.stale, lab.fresh, lab.rooted} == uploader.queue.pending(
                {lab.parent, lab.stale, lab.fresh, lab.rooted, lab.child}
            )
            assert await uploader.refill() == 0


async def test_refusals_across_paths_stop_the_tier(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A bucket that refuses every write: the uploader parks each path, then stops, and covers nothing."""
    lab = await _lab(tmp_path)
    monkeypatch.setattr(cold_tier, "STOP_AFTER_REFUSALS", 2)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        s3 = botocore.session.get_session().create_client("s3", endpoint_url=bucket.endpoint, region_name="us-east-1")
        s3.put_object(Bucket="cache", Key="nix-cache-info", Body=b"StoreDir: /nix/store\n")
        access, secret = bucket.read_only
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", access)
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", secret)
        async with _pynixd(lab, tmp_path, bucket.endpoint) as (_server, tier):
            async with _uploading(tier, workers=1) as uploader:
                with anyio.fail_after(60):
                    while not uploader.stopped:
                        await uploader.progress()
                assert uploader.queue.depth()["parked"] >= 2
            assert metrics.COLD_STOPPED._value.get() == 1
            assert await tier.covered({lab.parent, lab.child, lab.stale}) == set()


@pytest.mark.parametrize("verify", [True, False], ids=["verify", "trust-the-record"])
async def test_a_path_the_bucket_lost_stays(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify: bool) -> None:
    """Someone removes `parent`'s narinfo from the bucket after the upload recorded it.

    With `gc_cold_verify` the pass asks the bucket, deletes nothing and forgets the row; the next pass keeps
    `parent` and the `child` it names. The control: trusting the record deletes both, and `parent` is lost.
    """
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, verify=verify) as (server, tier):
            await tier.upload_closure({StorePath(lab.parent), StorePath(lab.stale)})
            s3 = botocore.session.get_session().create_client(
                "s3", endpoint_url=bucket.endpoint, region_name="us-east-1"
            )
            s3.delete_object(Bucket="cache", Key=f"{StorePath(lab.parent).hash_part()}.narinfo")
            first = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
            if verify:
                assert first.store_paths == set()
                assert await tier.covered({lab.parent, lab.child, lab.stale}) == {lab.child, lab.stale}
                second = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
                assert {str(path) for path in second.store_paths} == {lab.stale}
                assert {lab.parent, lab.child} <= await _valid(lab.store_path)
            else:
                assert {str(path) for path in first.store_paths} == {lab.stale, lab.parent, lab.child}
                assert lab.parent not in await _valid(lab.store_path)


async def _age_record(tier: ColdTier, paths: set[str]) -> None:
    """Record *paths* as covered long ago: a row as new as the bucket's answer stays."""
    await tier._db().held_by.record(tier.cold.held_key, paths, 1)


async def _until_covered(tier: ColdTier, paths: set[str], covered: set[str]) -> None:
    with anyio.fail_after(60):
        while await tier.covered(paths) != covered:
            await anyio.sleep(0.05)  # the record sends no event


async def _read(tier: ColdTier, path: str) -> None:
    async with aclosing(tier.cold.read_nar(StorePath(path), 0)) as chunks:
        async for _ in chunks:
            pass


@pytest.mark.parametrize("lost", ["narinfo", "nar"])
async def test_a_read_that_finds_a_path_lost_corrects_the_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lost: str
) -> None:
    """With no `gc_cold_verify`: the read drops the row, so the pass keeps the path the record would have let go."""
    lab = await _lab(tmp_path)
    paths = {lab.parent, lab.child, lab.stale}
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, verify=False) as (server, tier):
            await tier.upload_closure({StorePath(lab.parent), StorePath(lab.stale)})
            await _age_record(tier, paths)
            narinfo = await tier.cold.get_narinfo(StorePath(lab.parent))
            assert narinfo is not None
            key = narinfo.url if lost == "nar" else f"{StorePath(lab.parent).hash_part()}.narinfo"
            s3 = botocore.session.get_session().create_client(
                "s3", endpoint_url=bucket.endpoint, region_name="us-east-1"
            )
            s3.delete_object(Bucket="cache", Key=key)
            assert await tier.covered(paths) == paths
            with pytest.raises(NarGone):
                await _read(tier, lab.parent)
            await _until_covered(tier, paths, {lab.child, lab.stale})
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
    assert {str(path) for path in deleted.store_paths} == {lab.stale}
    assert {lab.parent, lab.child} <= await _valid(lab.store_path)


async def test_a_refused_read_says_nothing_about_the_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A 403 is about the credentials: a rotated key must not empty the record."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, verify=False) as (_server, tier):
            await tier.upload_closure({StorePath(lab.stale)})
            await _age_record(tier, {lab.stale})
            narinfo = await tier.cold.get_narinfo(StorePath(lab.stale))
            assert narinfo is not None
            assert tier.cold.losses is not None
            seen: list[str] = []
            monkeypatch.setattr(tier.cold.losses, "missing", seen.append)
            monkeypatch.setattr(tier.cold.bucket, "credentials", Credentials("rotated", "rotated"))
            assert await tier.cold.get_narinfo(StorePath(lab.stale)) is None
            with pytest.raises(NarGone) as gone:
                async with aclosing(tier.cold.stream_nar(narinfo)) as chunks:
                    async for _ in chunks:
                        pass
            assert gone.value.status == 403
            assert seen == []


@pytest.mark.parametrize("found_by", ["read", "verify"])
async def test_a_lost_path_goes_up_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, found_by: str) -> None:
    """The local store still has it, so the uploader the server runs puts it back, with no pressure and no restart."""
    lab = await _lab(tmp_path)
    dead = {lab.stale, lab.parent, lab.child}
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, workers=2) as (server, tier):
            uploader = server.cold_uploader
            assert uploader is not None
            await _cover(uploader, dead)
            await _age_record(tier, dead)
            s3 = botocore.session.get_session().create_client(
                "s3", endpoint_url=bucket.endpoint, region_name="us-east-1"
            )
            s3.delete_object(Bucket="cache", Key=f"{StorePath(lab.stale).hash_part()}.narinfo")
            assert not await tier.cold.holds(StorePath(lab.stale))
            if found_by == "read":
                assert await tier.cold.get_narinfo(StorePath(lab.stale)) is None
            else:
                assert (await Collector(server.ctx).run(PynixdGCAction.EXECUTE)).store_paths == set()
            with anyio.fail_after(60):
                while not await tier.cold.holds(StorePath(lab.stale)):
                    await anyio.sleep(0.05)  # a bucket sends no event
            await _until_covered(tier, dead, dead)


@pytest.mark.parametrize("verify", [True, False])
async def test_a_cold_store_whose_start_failed_still_keeps_what_it_lacks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify: bool
) -> None:
    """A failed start takes the cold store out of the stores. A collector that saw no tier there deleted the only copy
    of each dead path. nixidae/nixidae#2481."""
    lab = await _lab(tmp_path)
    dead = {lab.stale, lab.parent, lab.child}
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _server(lab, tmp_path, bucket.endpoint, verify=verify) as server:
            assert StoreId("cold") not in server.ctx.stores
            assert await _plan(server) == set()
            assert (await Collector(server.ctx).run(PynixdGCAction.EXECUTE)).store_paths == set()
            assert dead <= await _valid(lab.store_path)
            tier = await _start_the_cold_store_again(server, tmp_path)
            await tier.upload_closure({StorePath(lab.stale)})
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
    assert {str(path) for path in deleted.store_paths} == {lab.stale}


async def test_a_cold_store_that_starts_late_takes_the_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The first start fails and the second works. The uploader that the server runs then uploads, and what the bucket
    loses goes up again. nixidae/nixidae#2481."""
    lab = await _lab(tmp_path)
    dead = {lab.stale, lab.parent, lab.child}
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _server(lab, tmp_path, bucket.endpoint, workers=2) as server:
            tier = await _start_the_cold_store_again(server, tmp_path)
            await _until_covered(tier, dead, dead)
            assert server.cold_uploader is not None
            assert not server.cold_uploader.stopped
            await _age_record(tier, dead)
            s3 = botocore.session.get_session().create_client(
                "s3", endpoint_url=bucket.endpoint, region_name="us-east-1"
            )
            s3.delete_object(Bucket="cache", Key=f"{StorePath(lab.stale).hash_part()}.narinfo")
            assert await tier.cold.get_narinfo(StorePath(lab.stale)) is None
            with anyio.fail_after(60):
                while not await tier.cold.holds(StorePath(lab.stale)):
                    await anyio.sleep(0.05)  # a bucket sends no event


async def test_a_draining_server_uploads_to_no_late_cold_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The successor uploads. A drain with a pass in progress lets the restart loop go on. nixidae/nixidae#2481."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _server(lab, tmp_path, bucket.endpoint, workers=2) as server:
            before = server.cold_uploader
            assert before is not None
            server.draining = True
            tier = await _start_the_cold_store_again(server, tmp_path)
            await anyio.wait_all_tasks_blocked()
            assert server.cold_uploader is before
            assert tier.cold.losses is None
            server.draining = False


async def test_with_no_uploader_a_late_cold_store_still_corrects_the_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`gc_cold_workers = 0`: the watch for lost paths follows the store that serves. nixidae/nixidae#2481."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _server(lab, tmp_path, bucket.endpoint) as server:
            tier = await _start_the_cold_store_again(server, tmp_path)
            await tier.upload_closure({StorePath(lab.stale)})
            await _age_record(tier, {lab.stale})
            s3 = botocore.session.get_session().create_client(
                "s3", endpoint_url=bucket.endpoint, region_name="us-east-1"
            )
            s3.delete_object(Bucket="cache", Key=f"{StorePath(lab.stale).hash_part()}.narinfo")
            assert await tier.cold.get_narinfo(StorePath(lab.stale)) is None
            await _until_covered(tier, {lab.stale}, set())


@pytest.mark.parametrize("verify", [True, False])
async def test_a_cold_store_that_stops_still_keeps_what_it_lacks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify: bool
) -> None:
    """A store that stops, as after an error of its background loop, leaves the stores. The record still says what the
    bucket has, and without an answer from the bucket `gc_cold_verify` lets nothing go. nixidae/nixidae#2481."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, verify=verify) as (server, tier):
            await tier.upload_closure({StorePath(lab.stale)})
            await server.remove_store(StoreId("cold"), drain_timeout=0)
            deleted = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
    assert {str(path) for path in deleted.store_paths} == (set() if verify else {lab.stale})


async def test_another_store_that_comes_back_keeps_the_uploader_and_renews_the_stable_stores(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One uploader for one cold store. It asks the stable stores that serve, and not the object that failed."""
    lab = await _lab(tmp_path)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as bucket:
        async with _pynixd(lab, tmp_path, bucket.endpoint, workers=2) as (server, tier):
            uploader, losses = server.cold_uploader, tier.cold.losses
            assert uploader is not None
            await _cover(uploader, {lab.stale})
            stable = LocalBinaryCacheSpec(path=tmp_path / "stable", gc_stable=True).to_store("stable")
            assert await server.add_store(stable)
            server._start_cold_tier()
            assert server.cold_uploader is uploader
            assert tier.cold.losses is losses
            assert uploader.tier.stable == [stable]
