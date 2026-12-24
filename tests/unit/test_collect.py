"""The building blocks of `collectGarbage` (`pynixd_store.collect`).

Deletion and its count of bytes, the order a closure is deleted in, the
`.links` sweep, the lock, and the socket a client gives a root to while the
collector runs. The walk over the database is the engine's.
"""

from __future__ import annotations

import os
import resource
import socket
import sys
from functools import partial
from itertools import pairwise
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.protocol import Verbosity
from pynixd_store import collect
from pynixd_store.optimise import link_name
from pynixd_store.temp_roots import COLLECTOR_ACK

if TYPE_CHECKING:
    from pathlib import Path

STORE = "/nix/store"
HASH = "0" * 32


def test_store_base_name_takes_a_store_path_and_nothing_else() -> None:
    assert collect.store_base_name(f"{STORE}/{HASH}-hello", STORE) == f"{HASH}-hello"
    assert collect.store_base_name(f"{STORE}/{HASH}-hello/bin", STORE) is None
    assert collect.store_base_name(f"/other/{HASH}-hello", STORE) is None
    assert collect.store_base_name(f"{STORE}/{'e' * 32}-hello", STORE) is None
    assert collect.store_base_name(f"{STORE}/{HASH}_hello", STORE) is None
    assert collect.store_base_name(f"{STORE}/{HASH}-", STORE) is None
    assert collect.store_base_name(f"{STORE}/{HASH}-.-x", STORE) is None
    assert collect.store_base_name(f"{STORE}/{HASH}-.hidden", STORE) == f"{HASH}-.hidden"
    assert collect.store_base_name(f"{STORE}/tmp-123-4", STORE) is None


def test_delete_path_counts_files_with_one_or_two_links(tmp_path: Path) -> None:
    """`_deletePath` (`unix/file-system.cc:178`): three links or more free nothing."""
    tree = tmp_path / "tree"
    (tree / "sub").mkdir(parents=True)
    (tree / "one").write_bytes(b"a" * 10)
    (tree / "sub" / "two").write_bytes(b"b" * 100)
    os.link(tree / "sub" / "two", tmp_path / "two-link")
    (tree / "three").write_bytes(b"c" * 1000)
    os.link(tree / "three", tmp_path / "three-a")
    os.link(tree / "three", tmp_path / "three-b")
    (tree / "sub").chmod(0o555)
    tree.chmod(0o555)

    assert collect.delete_path(tree) == 110
    assert not tree.exists()


def _nested(top: Path, depth: int) -> None:
    """*depth* directories in *top*, one in the other, with a file in the last. The whole path passes `PATH_MAX`."""
    top.mkdir()
    fd = os.open(top, os.O_RDONLY)
    for _ in range(depth):
        os.mkdir("d", dir_fd=fd)
        inner = os.open("d", os.O_RDONLY, dir_fd=fd)
        os.close(fd)
        fd = inner
    os.close(os.open("file", os.O_CREAT | os.O_WRONLY, dir_fd=fd))
    os.close(fd)


def test_directories_nested_past_the_recursion_limit_go(tmp_path: Path) -> None:
    """A builder can make such an output, and one path that no delete can finish stops every collection."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard != resource.RLIM_INFINITY and hard < 4096:
        pytest.skip(f"a descriptor per level needs more than {hard}")
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, 4096), hard))
    try:
        _nested(tmp_path / "deep", 2100)
        collect.delete_path(tmp_path / "deep")
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))

    assert not (tmp_path / "deep").exists()


def test_a_delete_that_fails_closes_every_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The daemon runs on after a failed delete: a descriptor left open per failure would end it."""
    (tmp_path / "a" / "b" / "c").mkdir(parents=True)
    listed = os.listdir

    def refuse(fd: int) -> list[str]:
        names = listed(fd)
        if not names:
            raise PermissionError(1, "Operation not permitted")
        return names

    before = set(listed("/proc/self/fd")) if sys.platform == "linux" else None
    monkeypatch.setattr(os, "listdir", refuse)
    with pytest.raises(PermissionError):
        collect.delete_path(tmp_path / "a")
    monkeypatch.undo()
    if before is not None:
        assert len(listed("/proc/self/fd")) == len(before)


def test_what_cannot_be_unlinked_leaves_the_rest_deleted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The first failure is raised once the walk is done, as `deletePath` does."""
    top = tmp_path / "p"
    top.mkdir()
    for name in ("one", "stuck", "two"):
        (top / name).write_bytes(b"x")
    unlink = os.unlink

    def refuse(name: str, *, dir_fd: int) -> None:
        if name == "stuck":
            raise PermissionError(1, "Operation not permitted")
        unlink(name, dir_fd=dir_fd)

    monkeypatch.setattr(os, "unlink", refuse)
    with pytest.raises(collect.DeleteError, match=r"cannot unlink.*stuck"):
        collect.delete_path(top)
    monkeypatch.undo()

    assert [child.name for child in top.iterdir()] == ["stuck"]


def test_delete_path_of_nothing_frees_nothing(tmp_path: Path) -> None:
    assert collect.delete_path(tmp_path / "gone") == 0
    assert collect.delete_path(tmp_path / "gone" / "deeper") == 0


def test_topo_sort_puts_a_referrer_before_its_references() -> None:
    a, b, c = (f"{STORE}/{n * 32}-x" for n in "abc")
    references: dict[str, set[str]] = {a: {b, a}, b: {c}, c: set()}
    assert collect.topo_sort_paths({a, b, c}, references) == [a, b, c]
    # A reference outside the set does not order anything.
    assert collect.topo_sort_paths({a, c}, references) == [c, a]


def test_a_chain_of_references_has_no_longest_length() -> None:
    """Python's recursion ends at 1000: a deeper chain failed each collection that met it."""
    chain = [f"/nix/store/{index:032d}-p" for index in range(5000)]
    references = {referrer: {reference} for referrer, reference in pairwise(chain)}

    assert collect.topo_sort_paths(set(chain), references) == chain


def test_topo_sort_names_a_cycle() -> None:
    a, b = (f"{STORE}/{n * 32}-x" for n in "ab")
    with pytest.raises(collect.CycleError, match="cycle detected"):
        collect.topo_sort_paths({a, b}, {a: {b}, b: {a}})


def test_the_sweep_unlinks_what_no_file_shares(tmp_path: Path) -> None:
    links = tmp_path / ".links"
    links.mkdir()
    (links / "lonely").write_bytes(b"x" * 7)
    (links / "shared").write_bytes(b"y" * 50)
    os.link(links / "shared", tmp_path / "user-a")
    os.link(links / "shared", tmp_path / "user-b")

    sweep = collect.sweep_unused_links(links)

    assert sweep.unlinked == [links / "lonely"]
    assert [name for _, name in sweep.gone] == ["lonely"]
    assert sorted(os.listdir(links)) == ["shared"]
    assert sweep.actual_size == 50
    assert sweep.unshared_size == 100
    assert sweep.saving == 50 - sweep.overhead


def _linked(links: Path, path: Path) -> Path:
    entry = links / link_name(path)
    os.link(path, entry)
    return entry


def test_a_delete_notes_each_inode_with_another_link(tmp_path: Path) -> None:
    tree = tmp_path / "tree"
    (tree / "sub").mkdir(parents=True)
    (tree / "alone").write_bytes(b"never optimised")
    (tree / "sub" / "linked").write_bytes(b"optimised")
    os.link(tree / "sub" / "linked", tmp_path / "entry")
    (tree / "target").write_bytes(b"t")
    os.symlink("target", tree / "symlink")
    os.link(tree / "symlink", tmp_path / "symlink-entry", follow_symlinks=False)
    linked, symlink = os.lstat(tree / "sub" / "linked").st_ino, os.lstat(tree / "symlink").st_ino

    shared: dict[int, int] = {}
    collect.delete_path(tree, shared)

    assert shared == {linked: 1, symlink: 1}


def _dying(shared: dict[int, int]) -> set[int]:
    return {inode for inode, left in shared.items() if left == 1}


def test_only_the_entries_the_deletes_leave_unshared_go(tmp_path: Path) -> None:
    """An entry another path shares stays, and so does an entry of no deleted file: that is the sweep's."""
    links = tmp_path / ".links"
    links.mkdir()
    tree = tmp_path / "tree"
    tree.mkdir()
    (tree / "dying").write_bytes(b"only this path uses it")
    dying = _linked(links, tree / "dying")
    (tree / "shared").write_bytes(b"another store path uses it")
    shared_entry = _linked(links, tree / "shared")
    os.link(tree / "shared", tmp_path / "other-path-file")
    lonely = links / "lonely"
    lonely.write_bytes(b"dead before this collection")

    shared: dict[int, int] = {}
    collect.delete_path(tree, shared)

    assert _dying(shared) == {os.lstat(dying).st_ino}
    assert collect.unlink_unshared_links(links, _dying(shared)).unlinked == [dying]
    assert sorted(os.listdir(links)) == sorted([shared_entry.name, lonely.name])


def test_a_file_the_path_holds_twice_frees_its_entry(tmp_path: Path) -> None:
    """Two names in one path and the `.links` entry: three links, and the delete leaves the entry alone.

    Measured on dynhetz: 128 of 3000 store paths hold a non-empty file twice.
    """
    links = tmp_path / ".links"
    links.mkdir()
    tree = tmp_path / "tree"
    tree.mkdir()
    (tree / "LICENSE").write_bytes(b"the same text twice")
    entry = _linked(links, tree / "LICENSE")
    os.link(tree / "LICENSE", tree / "COPYING")

    shared: dict[int, int] = {}
    collect.delete_path(tree, shared)

    assert _dying(shared) == {os.lstat(entry).st_ino}
    assert collect.unlink_unshared_links(links, _dying(shared)).unlinked == [entry]


def test_an_entry_shared_again_after_the_delete_stays(tmp_path: Path) -> None:
    """An import that links a new file to the entry between the delete and the cleanup keeps it, in both lookups."""
    links = tmp_path / ".links"
    links.mkdir()
    (tmp_path / "file").write_bytes(b"shared again")
    entry = _linked(links, tmp_path / "file")
    inode = os.lstat(entry).st_ino
    shared: dict[int, int] = {}
    collect.delete_path(tmp_path / "file", shared)
    os.link(entry, tmp_path / "new-file")

    named = collect.unlink_named(links, {inode: entry.name})
    listed = collect.unlink_unshared_links(links, _dying(shared))

    assert named == collect.NamedLinks()
    assert listed.unlinked == []
    assert listed.kept == [(inode, entry.name)]
    assert entry.exists()


def test_no_links_directory_frees_nothing(tmp_path: Path) -> None:
    assert collect.unlink_unshared_links(tmp_path / ".links", {1}) == collect.ListedLinks()


def test_the_index_names_the_entry_it_frees(tmp_path: Path) -> None:
    """A row names the entry: it goes with no listing."""
    links = tmp_path / ".links"
    links.mkdir()
    (tmp_path / "file").write_bytes(b"indexed")
    entry = _linked(links, tmp_path / "file")
    inode = os.lstat(entry).st_ino
    os.unlink(tmp_path / "file")

    found = collect.unlink_named(links, {inode: entry.name})

    assert found == collect.NamedLinks(unlinked=[(inode, entry.name)])
    assert not entry.exists()


def test_a_row_whose_entry_is_gone_is_stale(tmp_path: Path) -> None:
    """Nix's collector removed the entry: the row goes, and nothing else does."""
    links = tmp_path / ".links"
    links.mkdir()

    assert collect.unlink_named(links, {42: "gone"}) == collect.NamedLinks(stale=[(42, "gone")])


def test_a_row_whose_name_holds_another_inode_is_stale(tmp_path: Path) -> None:
    """The name now holds another inode: that entry stays, and the dying inode needs the listing."""
    links = tmp_path / ".links"
    links.mkdir()
    (links / "reused").write_bytes(b"another file, one link")
    other = os.lstat(links / "reused").st_ino
    (tmp_path / "dying").write_bytes(b"its entry has another name")
    entry = _linked(links, tmp_path / "dying")
    inode = os.lstat(entry).st_ino
    os.unlink(tmp_path / "dying")

    found = collect.unlink_named(links, {inode: "reused"})
    listed = collect.unlink_unshared_links(links, {inode for inode, _ in found.stale})

    assert other != inode
    assert found == collect.NamedLinks(stale=[(inode, "reused")])
    assert listed.unlinked == [entry]
    assert (links / "reused").exists()


def test_the_listing_counts_every_entry(tmp_path: Path) -> None:
    links = tmp_path / ".links"
    links.mkdir()
    for name in ("a", "b", "c"):
        (links / name).write_bytes(name.encode())

    assert collect.unlink_unshared_links(links, set()).entries == 3
    assert sorted(collect.link_entries(links)) == sorted(
        (os.lstat(links / name).st_ino, name) for name in ("a", "b", "c")
    )


def test_the_sweep_needs_the_links_directory(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        collect.sweep_unused_links(tmp_path / ".links")


def test_a_locked_tmp_dir_is_skipped(tmp_path: Path) -> None:
    tmp = tmp_path / "tmp-1-2"
    tmp.mkdir()
    holder = collect.lock_tmp_dir(tmp)
    assert holder is not None
    try:
        assert collect.lock_tmp_dir(tmp) is None
    finally:
        os.close(holder)
    free = collect.lock_tmp_dir(tmp)
    assert free is not None
    os.close(free)


def test_the_gc_lock_is_exclusive(tmp_path: Path) -> None:
    first = os.open(tmp_path / "gc.lock", os.O_RDWR | os.O_CREAT)
    second = os.open(tmp_path / "gc.lock", os.O_RDWR)
    try:
        assert collect.try_gc_lock_exclusive(first)
        assert not collect.try_gc_lock_exclusive(second)
    finally:
        os.close(first)
        os.close(second)


class _Lines:
    def __init__(self) -> None:
        self.lines: list[tuple[Verbosity, str]] = []

    async def report(self, level: Verbosity, text: str) -> None:
        self.lines.append((level, text))


def _ask(path: Path, line: bytes) -> bytes:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.connect(str(path))
        sock.sendall(line)
        return sock.recv(1)


async def test_the_server_takes_a_root_and_answers_one(tmp_path: Path) -> None:
    """`gc.cc:463`: the hash part is kept, and the client gets `1`."""
    lines = _Lines()
    server = collect.RootsServer(STORE, lines.report)
    sock = tmp_path / "gc-socket" / "socket"
    async with anyio.create_task_group() as tg:
        await tg.start(partial(server.serve, sock))
        assert sock.stat().st_mode & 0o777 == 0o666
        assert await anyio.to_thread.run_sync(_ask, sock, f"{STORE}/{HASH}-hello\n".encode()) == COLLECTOR_ACK
        assert await anyio.to_thread.run_sync(_ask, sock, b"garbage\n") == COLLECTOR_ACK
        tg.cancel_scope.cancel()
    assert server.temp_roots == {HASH}
    assert (Verbosity.ERROR, "received garbage instead of a root from client") in lines.lines
    assert not server.hold(HASH)


async def test_the_answer_waits_for_the_deletion_of_that_path(tmp_path: Path) -> None:
    """`gc.cc:476`: a client that roots the path being deleted waits until it is gone."""
    server = collect.RootsServer(STORE, _Lines().report)
    sock = tmp_path / "socket"
    answered: list[bytes] = []

    async def client() -> None:
        answered.append(await anyio.to_thread.run_sync(_ask, sock, f"{STORE}/{HASH}-hello\n".encode()))

    async with anyio.create_task_group() as tg:
        await tg.start(partial(server.serve, sock))
        assert server.hold(HASH)
        tg.start_soon(client)
        with anyio.move_on_after(0.3):
            while HASH not in server.temp_roots:
                await anyio.sleep(0.01)
        await anyio.sleep(0.1)
        assert answered == []
        await server.release()
        with anyio.fail_after(5):
            while not answered:
                await anyio.sleep(0.01)
        tg.cancel_scope.cancel()
    assert answered == [COLLECTOR_ACK]


async def test_a_client_that_ends_with_its_answer_unread_ends_nothing(tmp_path: Path) -> None:
    """The reset reached the task group of the collection: any local user could end each one."""
    server = collect.RootsServer(STORE, _Lines().report)
    path = tmp_path / "socket"
    async with anyio.create_task_group() as tg:
        await tg.start(server.serve, path)

        def rude() -> None:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.settimeout(5)
                client.connect(str(path))
                client.sendall(f"{STORE}/{HASH}-a\n".encode())
                # The answer is in the buffer, and a close with unread bytes resets the connection.
                client.recv(1, socket.MSG_PEEK)

        with anyio.fail_after(10):
            for _ in range(5):
                await anyio.to_thread.run_sync(rude)
            async with await anyio.connect_unix(path) as polite:
                await polite.send(f"{STORE}/{'1' * 32}-b\n".encode())
                assert await polite.receive(1) == COLLECTOR_ACK
            # A cancel in the turn that brings the end of the stream fails in anyio's reader callback (nixidae/nixidae#1718).
            await anyio.wait_all_tasks_blocked()
        tg.cancel_scope.cancel()
    assert server.temp_roots == {HASH, "1" * 32}
