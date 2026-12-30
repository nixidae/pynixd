"""The trees of ``impure-cache`` in a bucket (``docs/design/cache-in-a-bucket.md``), with the real workers and an S3 server in this process."""

from __future__ import annotations

import contextlib
import errno
import os
import signal
import socket
import stat
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import msgspec
import pytest
from aiohttp import web

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.store_path import StorePath
from pynixd.config import ImpureCacheBucketSpec, ImpureCachePluginSpec, ProvisioningPoolSettings
from pynixd.plugins import closed_buckets, derivation_plugins
from pynixd.tree_objects import S3Objects, S3Trees
from pynixd_store.builder import impure_cache, tree_bucket, tree_worker
from pynixd_store.builder.impure_cache import ImpureCachePlugin, caches, close_key, delete_cache, open_key
from pynixd_store.builder.plugin import Lasting, PluginBuild, PluginContext, PluginError
from pynixd_store.builder.tree_bucket import Head, Mark, Programs, TreeBucket, TreeFault, read_mark, write_mark
from tests._conftest.signed_bucket import signed_bucket

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

    from tests._conftest.signed_bucket import SignedBucket

pytestmark = pytest.mark.skipif(os.uname().sysname != "Linux", reason="the workers live in Linux namespaces")

KEY = "k"
NOW = time.time()
MARK = "PYNIXD_TEST_OF_THE_WORKER"


def _url(endpoint: str) -> str:
    return f"s3://cache/pool?region=us-east-1&endpoint={endpoint}"


@dataclass
class Machine:
    """One machine of a pool: its own trees, and the bucket that it shares with the others."""

    root: Path
    trees: TreeBucket
    said: list[str] = field(default_factory=list)
    system: str = "x86_64-linux"

    @property
    def here(self) -> Path:
        return self.root / KEY

    @property
    def tree(self) -> Path:
        return self.here / "tree"

    @contextlib.asynccontextmanager
    async def build(self, *, passed: bool = True, synced: bool = False) -> AsyncIterator[Path]:
        """A build with the key, as ``sandbox_builder.py`` and ``local.py`` run one."""

        async def say(text: str) -> None:
            self.said.append(text)

        async with Lasting() as lasting:
            drv = BasicDerivation(
                outputs={},
                input_srcs=set(),
                platform=self.system,
                builder="/bin/sh",
                args=[],
                env={"impureCacheKey": KEY},
            )
            build = PluginBuild(
                StorePath(f"/nix/store/{'0' * 32}-x.drv"),
                drv,
                None,
                on_host=True,
                lasting=lasting,
                say=say,
                synced=synced,
            )
            async with ImpureCachePlugin(self.root, self.trees).prepare(build):
                yield self.tree
            assert delete_cache(self.root, KEY) is None, "the lock lasts until the save"
            lasting.passed = passed

    async def deleted(self) -> None:
        """The old tree is gone, while the build runs. Another process deletes it, and nothing says when it is done."""
        with anyio.fail_after(10):
            while any(name.startswith(".deleting-") for name in self.left()):
                await anyio.sleep(0.02)

    def left(self) -> list[str]:
        """What is beside the tree and its lock."""
        return sorted(p.name for p in self.root.iterdir() if p.name not in {KEY, f"{KEY}.lock", ".mounts"})


@pytest.fixture
async def bucket(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncIterator[SignedBucket]:
    # Only root mounts. `tests/root/test_impure_cache.py` has the mount.
    monkeypatch.setattr(impure_cache, "mount_clone", lambda *_, **__: tmp_path)
    monkeypatch.setattr(impure_cache, "unmount", lambda _: None)
    monkeypatch.setenv(MARK, str(tmp_path))
    async with signed_bucket(monkeypatch, tmp_path) as server:
        yield server


@pytest.fixture
def endpoint(bucket: SignedBucket) -> str:
    return bucket.endpoint


class Together(TreeBucket):
    """*trees* with another last step before the head."""

    __slots__ = ("_step",)

    def __init__(self, trees: TreeBucket, step: Callable[[tree_bucket.Objects, str], Awaitable[Head | None]]) -> None:
        super().__init__(trees.bucket, trees.programs)
        self._step = step

    async def _head_or_none(self, objects: tree_bucket.Objects, key: str) -> Head | None:
        return await self._step(objects, key)


def _machine(tmp_path: Path, name: str, endpoint: str) -> Machine:
    root = tmp_path / name
    root.mkdir()
    return Machine(root, TreeBucket(S3Trees(_url(endpoint)), Programs.found()))


def _listing(tree: Path) -> dict[bytes, tuple[object, ...]]:
    found: dict[bytes, tuple[object, ...]] = {}
    top = os.fsencode(tree)
    for root, directories, files in os.walk(top):
        for name in (b".", *directories, *files):
            path = os.path.join(root, name)
            st = os.lstat(path)
            content: object = None
            if stat.S_ISLNK(st.st_mode):
                content = os.readlink(path)
            elif stat.S_ISREG(st.st_mode):
                with open(path, "rb") as file:
                    content = file.read()
            size = 0 if stat.S_ISDIR(st.st_mode) else st.st_size
            found[os.path.relpath(path, top)] = (st.st_mode, st.st_mtime_ns, size, content)
    return found


def _fill(tree: Path) -> None:
    """Each kind of name and file that the page names."""
    (tree / "out/deep/er/est/of/all/seven").mkdir(parents=True)
    (tree / "out/deep/er/est/of/all/seven/f").write_text("deep")
    (tree / "empty").mkdir()
    (tree / "a\nnewline").write_text("one")
    with open(os.fsencode(tree) + b"/no-utf8-\xff\xfe", "wb") as file:
        file.write(b"two")
    (tree / "-rf").write_text("three")
    (tree / "run").write_text("#!/bin/sh")
    (tree / "run").chmod(0o755)
    (tree / "secret").write_text("x")
    (tree / "secret").chmod(0o400)
    (tree / "link").symlink_to("run")
    (tree / "nowhere").symlink_to("/nix/store/not-there")
    (tree / "twin").hardlink_to(tree / "run")
    (tree / "large").write_bytes(os.urandom(1 << 20) * 3)
    (tree / "closed").mkdir()
    (tree / "closed/f").write_text("in a directory that nobody may write")
    for at, path in enumerate([*sorted(tree.rglob("*")), tree]):
        os.utime(path, ns=(1, 1_700_000_000_123_456_789 + at), follow_symlinks=False)
    (tree / "closed").chmod(0o555)


async def test_a_tree_goes_to_another_machine_as_it_is(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tree_worker, "PACK_FILES", 2)  # this process alone: the worker's own limit stays
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    async with one.build() as tree:
        _fill(tree)
    async with two.build(passed=False, synced=True) as tree:
        assert _listing(tree) == _listing(one.tree)
        await two.deleted()
    assert (
        read_mark(two.here)
        == read_mark(one.here)
        == Mark(msgspec.json.decode(one.here.joinpath("tree.json").read_bytes())["generation"])
    )
    assert (one.left(), two.left()) == ([], [])
    assert "restore of the tree 'k': from 20" in two.said[0]


async def test_sockets_and_pipes_stay_behind(tmp_path: Path, endpoint: str) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    async with one.build() as tree:
        os.mkfifo(tree / "pipe")
        monkey = os.getcwd()
        os.chdir(tree)  # the name of a socket has at most 107 bytes
        try:
            with socket.socket(socket.AF_UNIX) as made:
                made.bind("socket")
        finally:
            os.chdir(monkey)
        (tree / "f").touch()
    async with two.build() as tree:
        assert [p.name for p in tree.iterdir()] == ["f"]


async def test_a_pass_that_is_not_saved_is_kept_when_another_machine_saves(
    tmp_path: Path, bucket: SignedBucket
) -> None:
    one, two = _machine(tmp_path, "one", bucket.endpoint), _machine(tmp_path, "two", bucket.endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("first")
    async with two.build():
        pass
    bucket.instead = lambda method, _key: web.Response(status=503) if method == "PUT" else None
    async with one.build() as tree:
        (tree / "f").write_text("only here")
    assert "failed" in one.said[-1]
    bucket.instead = lambda _method, _key: None
    async with two.build() as tree:
        (tree / "f").write_text("of two")
    async with one.build(passed=False) as tree:
        assert (tree / "f").read_text() == "only here"


async def test_a_tree_with_too_few_files_is_not_used(tmp_path: Path, bucket: SignedBucket) -> None:
    one, two = _machine(tmp_path, "one", bucket.endpoint), _machine(tmp_path, "two", bucket.endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("x")
    name = f"pool/trees/x86_64-linux/{KEY}/head.json"
    head = msgspec.json.decode(bucket.objects[name], type=Head)
    bucket.objects[name] = msgspec.json.encode(msgspec.structs.replace(head, files=head.files + 1))
    async with two.build(passed=False) as tree:
        assert list(tree.iterdir()) == []
    assert "it has 1 files" in two.said[0]


@pytest.mark.parametrize("last", ["one", "two"])
async def test_the_last_of_two_saves_at_once_counts_whole(tmp_path: Path, endpoint: str, last: str) -> None:
    """Both machines build from nothing, and each one's packs are in the bucket before the other one writes its head."""
    machines = {name: _machine(tmp_path, name, endpoint) for name in ("one", "two")}
    first = "two" if last == "one" else "one"
    written = {name: anyio.Event() for name in machines}
    packed = {name: anyio.Event() for name in machines}

    async def build(name: str) -> None:
        machine = machines[name]
        head = machine.trees._head_or_none  # noqa: SLF001 -- after the packs, before the head
        other = first if name == last else last

        async def together(objects: tree_bucket.Objects, key: str) -> Head | None:
            packed[name].set()
            await packed[other].wait()
            if name == last:
                await written[first].wait()
            return await head(objects, key)

        machine.trees = Together(machine.trees, together)
        async with machine.build() as tree:
            for at in range(3):
                (tree / f"{name}{at}").write_text(name)
        written[name].set()

    async with anyio.create_task_group() as tg:
        for name in machines:
            tg.start_soon(build, name)
    assert all(event.is_set() for event in packed.values()), "the control"
    three = _machine(tmp_path, "three", endpoint)
    async with three.build(passed=False) as tree:
        assert sorted(path.name for path in tree.iterdir()) == [f"{last}{at}" for at in range(3)]


async def test_a_full_disk_at_the_mark_fails_no_build(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def full(*_: object) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(tree_bucket, "write_mark", full)
    one = _machine(tmp_path, "one", endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("built")
    assert "No space left" in one.said[-1]


async def test_a_build_that_never_starts_its_builder_saves_nothing(
    tmp_path: Path, bucket: SignedBucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    one = _machine(tmp_path, "one", bucket.endpoint)

    def refused(*_: object, **__: object) -> Path:
        raise OSError("no mount")

    monkeypatch.setattr(impure_cache, "mount_clone", refused)
    with pytest.raises(OSError, match="no mount"):
        async with one.build():
            pytest.fail("the builder started")
    assert bucket.objects == {}
    assert delete_cache(one.root, KEY) is not None, "the lock is free"


async def test_a_build_without_the_bucket_takes_the_mark_away(tmp_path: Path, endpoint: str) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    async with one.build():
        pass
    drv = BasicDerivation(outputs={}, input_srcs=set(), platform="x", builder="x", args=[], env={"impureCacheKey": KEY})
    build = PluginBuild(StorePath(f"/nix/store/{'0' * 32}-x.drv"), drv, None, on_host=True)
    async with ImpureCachePlugin(one.root).prepare(build):
        pass
    assert read_mark(one.here) is None
    async with two.build(passed=False):
        pass


async def test_two_systems_with_one_key_have_two_trees(tmp_path: Path, endpoint: str) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    two.system = "aarch64-linux"
    async with one.build() as tree:
        (tree / "f").write_text("x86_64")
    async with two.build() as tree:
        assert list(tree.iterdir()) == []
    three = _machine(tmp_path, "three", endpoint)
    async with three.build(passed=False) as tree:
        assert (tree / "f").read_text() == "x86_64"


async def test_only_a_build_that_passed_is_saved(tmp_path: Path, endpoint: str) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("whole")
    async with one.build(passed=False) as tree:
        (tree / "f").write_text("broken")
    with pytest.raises(RuntimeError, match="ends early"):
        async with one.build() as tree:
            (tree / "f").write_text("worse")
            raise RuntimeError("ends early")
    async with two.build(passed=False) as tree:
        assert (tree / "f").read_text() == "whole"
    async with one.build(passed=False) as tree:
        assert (tree / "f").read_text() == "worse", "the tree of a failed build stays for the next try"


async def test_two_machines_take_turns(tmp_path: Path, endpoint: str) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    for turn in range(4):
        async with (one, two)[turn % 2].build() as tree:
            await (one, two)[turn % 2].deleted()
            seen = (tree / "turns").read_text() if turn else ""
            (tree / "turns").write_text(f"{seen}{turn}")
    assert (two.tree / "turns").read_text() == "0123"
    assert (one.left(), two.left()) == ([], []), "the older tree is deleted beside the build"


async def test_a_bucket_keeps_two_generations(tmp_path: Path, endpoint: str) -> None:
    one = _machine(tmp_path, "one", endpoint)
    made: list[str | None] = []
    for _ in range(4):
        async with one.build() as tree:
            (tree / "f").write_text("x")
        mark = read_mark(one.here)
        assert mark is not None
        made.append(mark.generation)
    async with one.trees.bucket.open() as objects:
        there = {name.split("/")[3] async for name in objects._bucket.names("trees/")}  # type: ignore[attr-defined]  # noqa: SLF001 -- the test's own look
    assert there == {"head.json", *made[-2:]}


async def test_a_cancel_during_the_save_keeps_the_head(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("first")
    head = tree_bucket.TreeBucket._head_or_none  # noqa: SLF001 -- the last step before the head
    with anyio.CancelScope() as scope:

        async def cancelled(self: TreeBucket, objects: tree_bucket.Objects, key: str) -> Head | None:
            scope.cancel()
            await anyio.lowlevel.checkpoint()
            return await head(self, objects, key)

        monkeypatch.setattr(TreeBucket, "_head_or_none", cancelled)
        async with one.build() as tree:
            (tree / "f").write_text("second")
    assert scope.cancelled_caught
    monkeypatch.setattr(TreeBucket, "_head_or_none", head)
    assert one.left() == []
    assert (mark := read_mark(one.here)) is not None
    assert mark.unsaved
    assert delete_cache(one.root, "other") == 0
    async with two.build(passed=False) as tree:
        assert (tree / "f").read_text() == "first"
    async with one.build() as tree:
        assert (tree / "f").read_text() == "second", "an unsaved pass is newer than the bucket's"
    assert (mark := read_mark(one.here)) is not None
    assert not mark.unsaved


STEPS = ("read", "links", "write", "delete_below")


@pytest.mark.parametrize("after", [False, True], ids=["before", "after"])
@pytest.mark.parametrize(
    ("what", "step"),
    [
        ("restore", "read"),
        ("restore", "links"),
        *(("save", step) for step in STEPS),
        ("save", "answer"),
        ("restore", "answer"),
    ],
)
async def test_a_cancel_at_each_step(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch, what: str, step: str, after: bool
) -> None:
    """Whatever ends a build, the bucket has a whole tree, the lock is free, and no worker is left."""
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    for _ in range(3):
        async with one.build() as tree:
            (tree / "f").write_text("whole")
    machine = two if what == "restore" else one
    owner = tree_bucket._Worker if step == "answer" else S3Objects  # noqa: SLF001 -- each place where a restore or a save waits
    real = getattr(owner, step)
    reached: list[str] = []
    with anyio.CancelScope() as scope:

        async def cancelled(*args: object) -> object:
            answer = await real(*args) if after else None
            reached.append(step)
            scope.cancel()
            await anyio.lowlevel.checkpoint()
            return answer

        if what == "restore":
            monkeypatch.setattr(owner, step, cancelled)
        async with machine.build() as tree:
            monkeypatch.setattr(owner, step, cancelled)
            (tree / "f").write_text("whole")
    assert reached, "the control"
    monkeypatch.setattr(owner, step, real)
    assert scope.cancelled_caught
    assert not _workers()
    assert not any(name.startswith(".filling-") for name in machine.left())
    three = _machine(tmp_path, "three", endpoint)
    for each in (three, one, two):
        async with each.build(passed=False) as tree:
            assert (tree / "f").read_text() == "whole"
            await each.deleted()


async def test_a_pynixd_that_is_killed_leaves_no_worker_and_no_lock(tmp_path: Path, bucket: SignedBucket) -> None:
    one, two = _machine(tmp_path, "one", bucket.endpoint), _machine(tmp_path, "two", bucket.endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("whole")
    asked = anyio.Event()

    def instead(_method: str, key: str) -> Awaitable[None] | None:
        if not key.endswith("/0001"):
            return None
        asked.set()
        return anyio.sleep_forever()

    bucket.instead = instead
    code = _OTHER_PYNIXD.format(url=_url(bucket.endpoint), root=str(two.root))
    async with await anyio.open_process([sys.executable, "-c", code], stdout=None, stderr=None) as other:
        with anyio.fail_after(20):
            await asked.wait()
        assert any(name.startswith(".filling-") for name in two.left()), "the control"
        other.kill()
    with anyio.fail_after(10):
        while _workers():
            await anyio.sleep(0.02)
    bucket.instead = lambda _method, _key: None
    async with two.build(passed=False) as tree:
        assert (tree / "f").read_text() == "whole"
        await two.deleted()
    assert two.left() == []


@pytest.mark.parametrize("fault", ["silent", "refused"])
async def test_a_pack_that_never_comes_costs_the_limit_and_no_build(
    tmp_path: Path, bucket: SignedBucket, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    monkeypatch.setattr(tree_bucket, "LIMIT_SECONDS", 4.0)
    one, two = _machine(tmp_path, "one", bucket.endpoint), _machine(tmp_path, "two", bucket.endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("whole")

    def instead(method: str, key: str) -> Awaitable[None] | web.StreamResponse | None:
        if method != "GET" or not key.endswith("/0001"):
            return None
        return anyio.sleep_forever() if fault == "silent" else web.Response(status=403)

    bucket.instead = instead
    with anyio.fail_after(12):
        async with two.build() as tree:
            assert list(tree.iterdir()) == []
            assert not _workers()
    assert ("it took more than 4 s" if fault == "silent" else "error: 403") in two.said[0]
    assert "save of the tree 'k': 0 files" in two.said[1]


_OTHER_PYNIXD = """
import anyio
from pathlib import Path
from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.store_path import StorePath
from pynixd.tree_objects import S3Trees
from pynixd_store.builder.impure_cache import open_key
from pynixd_store.builder.plugin import PluginBuild
from pynixd_store.builder.tree_bucket import Programs, TreeBucket

async def main():
    drv = BasicDerivation(outputs={{}}, input_srcs=set(), platform="x86_64-linux", builder="x", args=[], env={{}})
    build = PluginBuild(StorePath("/nix/store/" + "0" * 32 + "-x.drv"), drv, None, on_host=True)
    root = Path({root!r})
    lock = open_key(root, "k")
    async with TreeBucket(S3Trees({url!r}), Programs.found()).restored(root, "k", build):
        pass

anyio.run(main)
"""


async def test_a_cancel_during_the_restore_leaves_nothing(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("first")
    answer = tree_bucket._Worker.answer  # noqa: SLF001 -- the moment when the workers run
    workers: list[int] = []
    with anyio.CancelScope() as scope:

        async def cancelled(self: tree_bucket._Worker) -> dict[str, object]:  # noqa: SLF001
            workers.extend(_workers())
            scope.cancel()
            return await answer(self)

        monkeypatch.setattr(tree_bucket._Worker, "answer", cancelled)  # noqa: SLF001
        async with two.build():
            pytest.fail("the build started")
    monkeypatch.setattr(tree_bucket._Worker, "answer", answer)  # noqa: SLF001
    assert workers, "the control"
    assert not _workers()
    assert delete_cache(two.root, KEY) == 0, "the lock is free, and there is no tree"
    assert all(name.startswith(".deleting-") for name in two.left())


def _workers() -> list[int]:
    """The workers of this test. Others run beside it, in processes of their own."""
    mine = f"{MARK}={os.environ[MARK]}".encode()
    found: list[int] = []
    for entry in Path("/proc").iterdir():
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            if (
                entry.name.isdecimal()
                and b"pynixd_store.builder.tree_worker" in (entry / "cmdline").read_bytes()
                and mine in (entry / "environ").read_bytes().split(b"\0")
            ):
                found.append(int(entry.name))
    return found


async def test_a_broken_restore_uses_the_tree_that_is_here(tmp_path: Path, endpoint: str) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    async with two.build() as tree:
        (tree / "f").write_text("older")
    async with one.build() as tree:
        (tree / "f").write_text("newer")
    mark = read_mark(one.here)
    assert mark is not None
    async with one.trees.bucket.open() as objects:
        await objects.write(f"trees/x86_64-linux/{KEY}/{mark.generation}/0001", b"no zstd")
    async with two.build(passed=False) as tree:
        assert (tree / "f").read_text() == "older"
    assert "failed, and the build goes on without it: " in two.said[-1]
    async with two.build(passed=False):
        assert "left out, as it failed before" in two.said[-1]
    two.trees._quiet_until.clear()  # noqa: SLF001 -- ten minutes later
    async with one.build():
        pass
    async with two.build(passed=False) as tree:
        assert (tree / "f").read_text() == "newer", "the machine does not stay cold"


async def test_a_pack_that_went_is_no_failure_when_there_is_a_newer_head(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    one, two = _machine(tmp_path, "one", endpoint), _machine(tmp_path, "two", endpoint)
    async with one.build() as tree:
        (tree / "f").write_text("old")
    fill = TreeBucket._fill  # noqa: SLF001 -- after the head is read

    async def late(self: TreeBucket, objects: tree_bucket.Objects, *rest: object) -> None:
        monkeypatch.setattr(TreeBucket, "_fill", fill)
        for text in ("newer", "newest"):
            async with one.build() as tree:
                (tree / "f").write_text(text)
        await fill(self, objects, *rest)  # type: ignore[arg-type]  # handed through

    monkeypatch.setattr(TreeBucket, "_fill", late)
    async with two.build(passed=False) as tree:
        assert (tree / "f").read_text() == "newest"


async def test_a_pack_writes_nothing_outside_the_tree(tmp_path: Path, endpoint: str) -> None:
    """A machine that somebody took over puts a link out of the tree into one pack, and a file behind the link into it."""
    outside = tmp_path / "outside"
    outside.mkdir()
    bad = tmp_path / "bad"
    (bad / "way").mkdir(parents=True)
    (bad / "way/f").write_text("evil")
    # As root's: another owner fails in a namespace with one id, before the link counts.
    tar = [Programs.found().tar, "--create", "--owner=0", "--group=0", f"--directory={bad}"]
    behind = (await anyio.run_process([*tar, "way/f"])).stdout
    (bad / "way/f").unlink()
    (bad / "way").rmdir()
    (bad / "way").symlink_to(outside)
    link = (await anyio.run_process([*tar, "way"])).stdout
    zstd = [Programs.found().zstd, "-q", "-c"]
    one = _machine(tmp_path, "one", endpoint)
    async with one.trees.bucket.open() as objects:
        for at, pack in enumerate((link, behind)):
            packed = (await anyio.run_process(zstd, input=pack)).stdout
            await objects.write(f"trees/x86_64-linux/{KEY}/{'a' * 16}/{at:04d}", packed)
        await objects.write(
            f"trees/x86_64-linux/{KEY}/head.json",
            msgspec.json.encode(Head(1, "a" * 16, None, time.time(), packs=2, files=1, bytes=4)),
        )
    async with one.build(passed=False) as tree:
        assert list(tree.iterdir()) == [], one.said
    assert list(outside.iterdir()) == []
    assert "failed" in one.said[0]


@pytest.mark.parametrize(
    ("head", "says"),
    [
        (Head(2, "a" * 16, packs=1, saved=NOW), "the bucket has none"),
        (Head(1, "a" * 16, packs=1, saved=1e9), "the bucket has none"),
        (Head(1, "../../other", packs=1, saved=NOW), "names what no pynixd writes"),
        (Head(1, "a" * 16, "../x", packs=1, saved=NOW), "names what no pynixd writes"),
        (Head(1, "a" * 16, packs=10**9, saved=NOW), "names what no pynixd writes"),
        (Head(1, "a" * 16, packs=3, saved=NOW), "error: 404"),
        (Head(1, "a" * 16, packs=1, saved=NOW, packed=-1), "numbers that no pynixd writes"),
        (Head(1, "a" * 16, packs=1, saved=1e300), "numbers that no pynixd writes"),
        (Head(1, "a" * 16, packs=1, saved=NOW, bytes=10**18), "and the disk has"),
        (b"{", "is not one"),
    ],
    ids=["format", "age", "generation", "previous", "packs", "gone", "negative", "future", "space", "json"],
)
async def test_a_head_that_no_restore_can_use(tmp_path: Path, endpoint: str, head: Head | bytes, says: str) -> None:
    one = _machine(tmp_path, "one", endpoint)
    async with one.trees.bucket.open() as objects:
        await objects.write(
            f"trees/x86_64-linux/{KEY}/head.json", head if isinstance(head, bytes) else msgspec.json.encode(head)
        )
    async with one.build(passed=False) as tree:
        assert list(tree.iterdir()) == []
    assert says in one.said[0]


async def test_a_bucket_that_never_answers_ends_at_the_limit(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tree_bucket, "LIMIT_SECONDS", 1.0)
    with socket.create_server(("127.0.0.1", 0)) as silent:
        one = _machine(tmp_path, "one", f"http://127.0.0.1:{silent.getsockname()[1]}")
        with anyio.fail_after(15):
            async with one.build() as tree:
                (tree / "f").write_text("built")
            async with one.build():
                pass
    assert ["it took more than 1 s" in said for said in one.said] == [True, True, False, False]
    assert ["left out" in said for said in one.said] == [False, False, True, True]
    assert (mark := read_mark(one.here)) == Mark(None, unsaved=True), mark


@pytest.mark.parametrize("fault", ["busy", "cut"])
@pytest.mark.parametrize("method", ["GET", "PUT"])
async def test_a_pack_that_fails_once_is_sent_again(
    tmp_path: Path, bucket: SignedBucket, fault: str, method: str
) -> None:
    one, two = _machine(tmp_path, "one", bucket.endpoint), _machine(tmp_path, "two", bucket.endpoint)
    failed: set[str] = set()

    def once(asked: str, key: str) -> web.StreamResponse | None:
        if asked != method or not key[-4:].isdecimal() or key in failed:
            return None
        failed.add(key)
        if fault == "busy":
            return web.Response(status=503)
        # Fewer bytes than the header says: the connection ends in the middle of the pack.
        cut = web.Response(body=bucket.objects.get(key, b"")[:20], headers={"Content-Length": "4000"})
        cut.force_close()
        return cut

    bucket.instead = once
    async with one.build() as tree:
        _fill(tree)
    async with two.build(passed=False) as tree:
        assert _listing(tree) == _listing(one.tree)
    assert len(failed) == 2, "the control: the directories, and the files"
    again = 2 if method == "GET" else 0
    assert f" s, {again} asked for again, " in two.said[0], "a slow restore says whether its connections failed"


async def test_a_worker_that_is_killed_fails_no_build(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    one = _machine(tmp_path, "one", endpoint)
    answer = tree_bucket._Worker.answer  # noqa: SLF001 -- the moment when the workers run

    async def killed(self: tree_bucket._Worker) -> dict[str, object]:  # noqa: SLF001
        for pid in _workers():
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)
        return await answer(self)

    monkeypatch.setattr(tree_bucket._Worker, "answer", killed)  # noqa: SLF001
    async with one.build() as tree:
        (tree / "f").write_text("built")
    assert "the worker ended without an answer" in one.said[-1]
    assert one.left() == []
    assert read_mark(one.here) == Mark(None, unsaved=True)


async def test_a_bucket_that_refuses_fails_no_build(
    tmp_path: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wrong")
    one = _machine(tmp_path, "one", endpoint)
    async with one.build() as tree:
        assert tree.is_dir()
    assert "HTTP 403" in one.said[0]


async def test_a_link_with_a_bad_signature_is_refused(tmp_path: Path, endpoint: str) -> None:
    """The control for each test above: the server checks a signed link."""
    one = _machine(tmp_path, "one", endpoint)
    async with one.trees.bucket.open() as objects:
        await objects.write("f", b"x")
        (link,) = await objects.links("GET", ["f"], 60)
    curl = [Programs.found().curl, "--silent", "--fail"]
    # Not `subprocess.run`: the server is in this event loop.
    assert (await anyio.run_process([*curl, link])).stdout == b"x"
    other = link[:-1] + ("0" if link[-1] != "0" else "1")
    assert (await anyio.run_process([*curl, other], check=False)).returncode == 22


def test_the_collector_leaves_a_tree_that_is_being_filled(tmp_path: Path) -> None:
    (tmp_path / ".filling-a-b-01234567/tree").mkdir(parents=True)
    (piece,) = caches(tmp_path)
    assert piece.garbage
    lock = open_key(tmp_path, "a-b")
    try:
        assert delete_cache(tmp_path, piece.name) is None
    finally:
        close_key(lock)
    assert delete_cache(tmp_path, piece.name) is not None
    assert not (tmp_path / piece.name).exists()


def test_a_mark_that_is_cut_counts_as_none(tmp_path: Path) -> None:
    write_mark(tmp_path, Mark("a" * 16))
    assert read_mark(tmp_path) == Mark("a" * 16)
    (tmp_path / "tree.json").write_text('{"gen')
    assert read_mark(tmp_path) is None


def test_a_program_that_fails_before_the_last_one_is_seen() -> None:
    """A download that broke can leave a pack that the next programs take as whole."""
    shell = ["/bin/sh", "-c"]
    tree_worker._pipe([*shell, "echo x"], [*shell, "read x"])  # noqa: SLF001 -- the control
    with pytest.raises(tree_worker.WorkerError, match="sh: exit status 3"):
        tree_worker._pipe([*shell, "echo x; exit 3"], [*shell, "read x"])  # noqa: SLF001 -- each pack goes through it


def test_packs_are_cut_by_size_and_number() -> None:
    files = [(b"big", 100), *((b"f%d" % at, 4) for at in range(5))]
    assert tree_worker.cut(files, most_bytes=10, most_files=100) == [[b"big"], [b"f0", b"f1"], [b"f2", b"f3"], [b"f4"]]
    assert tree_worker.cut(files, most_bytes=1000, most_files=4) == [[b"big", b"f0", b"f1", b"f2"], [b"f3", b"f4"]]


def test_the_settings_give_the_plugin_its_bucket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    spec = ImpureCachePluginSpec.model_validate(
        {"kind": "impure-cache", "bucket": {"url": "s3://Name/prefix?region=eu-north-1"}}
    )
    assert closed_buckets(derivation_plugins([spec], PluginContext(tmp_path))) == {"name"}
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(PluginError, match="needs 'curl'"):
        derivation_plugins([spec], PluginContext(tmp_path))


@pytest.mark.parametrize("url", ["https://b/p", "s3://b", "s3://b/", "s3:///p"])
def test_a_bucket_needs_a_name_and_a_prefix(url: str) -> None:
    with pytest.raises(ValueError, match="bucket"):
        ImpureCachePluginSpec.model_validate({"kind": "impure-cache", "bucket": {"url": url}})


def test_a_pool_without_a_bucket_sends_no_new_field() -> None:
    """An older installer refuses a field that it does not know."""
    assert ImpureCachePluginSpec(kind="impure-cache").model_dump(mode="json", exclude_none=True) == {
        "kind": "impure-cache"
    }


async def test_a_file_that_one_upload_cannot_take_is_said(tmp_path: Path, endpoint: str) -> None:
    one = _machine(tmp_path, "one", endpoint)
    async with one.build() as tree:
        with (tree / "huge").open("wb") as file:
            file.truncate(tree_worker.MOST_OBJECT_BYTES + 1)
    assert "'huge' is larger than" in one.said[-1]


def test_a_fault_says_whether_an_object_went() -> None:
    assert (TreeFault("x").gone, TreeFault("x", gone=True).gone) == (False, True)


def test_a_pool_whose_machines_keep_large_results() -> None:
    def pool(bucket: dict[str, object] | None) -> ProvisioningPoolSettings:
        plugin = {"kind": "impure-cache"} | ({} if bucket is None else {"bucket": bucket})
        return ProvisioningPoolSettings.model_validate(
            {"name": "p", "template": "t", "systems": ["x"], "derivation_plugins": [plugin]}
        )

    url = "s3://name/a/prefix/?region=eu-north-1&profile=mine"
    assert [pool(None).keeps_results, pool({"url": url}).keeps_results] == [False, False]
    assert pool({"url": url, "publish_from": 5}).keeps_results
    with pytest.raises(ValueError, match="publish_from"):
        pool({"url": url, "publish_from": 0})
    with pytest.raises(ValueError, match="inputs_from needs publish_from"):
        pool({"url": url, "inputs_from": 5})
    results = ImpureCacheBucketSpec(url=url, publish_from=5).results()
    assert (results.key, results.region, results.profile) == ("a/prefix/results", "eu-north-1", "mine")
    assert (results.trusted, results.writable, results.secret_key) == (True, True, None)
