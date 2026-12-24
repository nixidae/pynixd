"""The liveness mirror reads roots the way Nix does, and closes them in SQL.

Root enumeration mirrors `gc.cc:231` (`findRoots`) and `local-gc.cc`
(`/proc` scan): links, indirect links, plain files, processes, temporary
roots. A direct link through a missing target names nothing, in Nix and
here; an indirect chain is followed lexically, because a chroot store's
files live under its root and the intermediate dangles by construction.
The closure stays one recursive CTE over Nix's own tables, so the only
Python graph logic is the oracle below, which cross-checks the query on
fixtures small enough to read. Production agreement with Nix is
`test_liveness_tracker`; this file proves the pieces.
"""

from __future__ import annotations

import errno
import fcntl
import os
import re
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING, Any

import pytest
import structlog
from pydantic import ValidationError

from pynixd.config import LocalSocketStoreSpec
from pynixd_store.db_migrations import LIVENESS_ROOT_TABLE, LIVENESS_TABLE
from pynixd_store.liveness import (
    HostRootError,
    RootsTracker,
    _seed_or_reap_temp_file,
    _walk_temp_roots,
    query_live_set,
    read_snapshot,
    refresh_roots,
    unlink_stale_auto_roots,
    walk_stable,
    walk_volatile,
    write_snapshot,
)
from pynixd_store.root_labels import LabeledRoot, label_roots, link_group, matches
from pynixd_store.sqlite_db import SqliteDatabase
from tests.unit.temp_root_owner import live_temp_root

if TYPE_CHECKING:
    from pathlib import Path

HASH_A = "00000000000000000000000000000001"
HASH_B = "00000000000000000000000000000002"
HASH_C = "00000000000000000000000000000003"
HASH_D = "00000000000000000000000000000004"


def _layout(root: Path) -> tuple[Path, Path, Path, dict[str, str]]:
    """A state dir with every root shape, all final targets real files.

    Final targets exist; only a missing final target names nothing, in Nix
    and here. Intermediates are followed lexically either way: see
    `test_stable_walk_roots_through_a_dangling_intermediate`. `proc` is a
    fake process tree; the last mapping holds the store, its paths, and the
    environment block each name.
    """
    store = root / "store"
    store.mkdir()
    paths = {}
    for hash_part, name in ((HASH_A, "a"), (HASH_B, "b"), (HASH_C, "c"), (HASH_D, "d")):
        path = store / f"{hash_part}-{name}"
        path.write_text("x")  # noqa: ASYNC240 -- test setup
        paths[name] = str(path)

    state = root / "state"
    (state / "gcroots" / "auto" / "sub").mkdir(parents=True)
    (state / "profiles").mkdir(parents=True)
    (state / "temproots").mkdir(parents=True)
    proc = root / "proc"
    (proc / "123" / "fd").mkdir(parents=True)

    auto = state / "gcroots" / "auto"
    (auto / "direct").symlink_to(paths["a"])
    (auto / "dangling").symlink_to(root / "nowhere")
    (auto / "sub" / "nested").symlink_to(paths["b"])
    (auto / "indirect").symlink_to("rel-target")
    (auto / "rel-target").symlink_to(paths["c"])
    (state / "profiles" / "profile").symlink_to(paths["a"])

    pid = proc / "123"
    (pid / "exe").symlink_to(f"{paths['c']}-prog")
    (pid / "cwd").symlink_to("/tmp")
    (pid / "fd" / "0").symlink_to("/dev/null")
    (pid / "fd" / "3").symlink_to(paths["a"])
    (pid / "maps").write_text(  # noqa: ASYNC240 -- test setup
        "7f000000-7f100000 r--p 00000000 00:01 1 /lib/libc.so\n"
        f"7f100000-7f200000 r--p 00000000 00:01 2 {paths['b']}\n"
        "7f200000-7f300000 r--p 00000000 00:01 3\n"
    )
    (pid / "environ").write_bytes(b"PATH=/bin\x00NIX_STORE=" + f"{paths['a']}-env".encode() + b"\x00")
    (proc / "notapid").mkdir()
    (proc / "sys" / "kernel").mkdir(parents=True)
    (proc / "sys" / "kernel" / "modprobe").write_text(f"{paths['c']}-modprobe\n")  # noqa: ASYNC240 -- test setup
    return state, proc, auto, paths


def _reference_bfs(seeds: set[str], refs: dict[str, set[str]], derivers: dict[str, str | None]) -> set[str]:
    """The oracle: the same three branches as the CTE, walked in Python.

    References transitively, derivers, and the references of derivers. Any
    disagreement with `QUERY_LIVE_SET` on a fixture is a fault in one of
    the two, and the fixture is small enough to tell which.
    """
    seen: set[str] = set()
    queue = list(seeds)
    while queue:
        node = queue.pop()
        if node in seen:
            continue
        seen.add(node)
        deriver = derivers.get(node)
        for edge in list(refs.get(node, ())) + ([deriver] if deriver else []):
            if edge not in seen:
                queue.append(edge)
    return seen


def test_stable_walk_names_every_link_shape(tmp_path: Path) -> None:
    state, _proc, auto, paths = _layout(tmp_path)

    found = walk_stable(state, str(tmp_path / "store"), host_root=None)

    assert found == {
        str(auto / "direct"): (paths["a"], "gcroot"),
        str(auto / "sub" / "nested"): (paths["b"], "gcroot"),
        # The intermediate only: Nix attributes an indirect root to the
        # link it resolved through (`gc.cc:275`), not to the link that
        # named it. Retargeting either still changes a row, which is the
        # signal the refresh diffs on.
        str(auto / "rel-target"): (paths["c"], "gcroot"),
        str(state / "profiles" / "profile"): (paths["a"], "profile"),
    }


def test_stable_walk_follows_an_absolute_link_outside_the_store(tmp_path: Path) -> None:
    """`/run/booted-system` is absolute and outside the store, and Nix follows it.

    `gc.cc:262` resolves every target outside the store against the link,
    absolute or relative. Only a relative target took that path here, so
    the booted and current system links rooted nothing and the production
    mirror diverged by tens of thousands of paths.

    Perturbation: restore the early return for absolute targets and this fails.
    """
    state = tmp_path / "state"
    (state / "gcroots" / "auto").mkdir(parents=True)
    outside = tmp_path / "run"
    outside.mkdir()
    store = tmp_path / "store"
    store.mkdir()
    target = store / f"{HASH_A}-sys"
    target.write_text("x")  # noqa: ASYNC240 -- test setup
    (outside / "booted-system").symlink_to(target)
    (state / "gcroots" / "auto" / "sys").symlink_to(outside / "booted-system")

    assert walk_stable(state, str(store), host_root=None) == {
        str(outside / "booted-system"): (str(target), "gcroot"),
    }


def test_stable_walk_roots_through_a_dangling_intermediate(tmp_path: Path) -> None:
    """An indirect root whose intermediate dangles still roots its store path.

    A chroot store keeps its files under its root, so the absolute store
    path behind an outside link never exists on the host filesystem -- the
    intermediate dangles by construction. Nix follows the chain lexically
    anyway (measured: `--print-live` names the path), so the walk stats
    nothing in it: only the final target's absence names nothing, as the
    `dangling` link above still proves. Requiring the intermediate to exist
    blinds the planner to every such root, and the LRU plan collects a live
    path. Case: the gc_max_age failures.

    Perturbation: gate the second arm of `_walk_link` on `exists()` and this fails.
    """
    state = tmp_path / "state"
    auto = state / "gcroots" / "auto"
    auto.mkdir(parents=True)
    outside = tmp_path / "run"
    outside.mkdir()
    store = tmp_path / "store"
    missing = f"{store}/{HASH_A}-rooted"
    (outside / "root-link").symlink_to(missing)
    (auto / "abc123").symlink_to(outside / "root-link")

    assert walk_stable(state, str(store), host_root=None) == {
        str(outside / "root-link"): (missing, "gcroot"),
    }


def test_volatile_walk_reads_processes_and_temp_roots(tmp_path: Path) -> None:
    """Processes, mappings, environments -- and both NUL-separated temp roots.

    One temp file holds two paths; a line splitter sees one blob and seeds
    neither. The file has a living owner: an unlocked temp file is a stale
    file (`gc.cc:193`), and the walk under test reaps those.
    Perturbation: split the temp file on lines and `d` leaves this set.
    """
    state, proc, _auto, paths = _layout(tmp_path)
    content = f"{paths['b']}\x00{paths['d']}\x00not-a-path\x00".encode()
    with live_temp_root(state, "999", content):
        assert walk_volatile(state, str(tmp_path / "store"), proc) == {
            f"{paths['c']}-prog",
            paths["a"],
            paths["b"],
            paths["d"],
            f"{paths['a']}-env",
            f"{paths['c']}-modprobe",
        }


def _tiny_db(path: Path) -> None:
    """A -> B -> C, and D derives A: every closure branch on four rows."""
    a = "/fake/store/00000000000000000000000000000001-a"
    b = "/fake/store/00000000000000000000000000000002-b"
    c = "/fake/store/00000000000000000000000000000003-c"
    d = "/fake/store/00000000000000000000000000000004-d"
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("CREATE TABLE ValidPaths (id INTEGER PRIMARY KEY, path TEXT UNIQUE, deriver TEXT)")
        conn.execute("CREATE TABLE Refs (referrer INTEGER, reference INTEGER)")
        conn.execute(f"CREATE TABLE {LIVENESS_ROOT_TABLE} (link TEXT PRIMARY KEY, target TEXT, kind TEXT)")
        conn.execute(f"CREATE TABLE {LIVENESS_TABLE} (path TEXT PRIMARY KEY, epoch INTEGER)")
        conn.execute("INSERT INTO ValidPaths VALUES (1, ?, ?)", (a, d))
        conn.execute("INSERT INTO ValidPaths VALUES (2, ?, NULL)", (b,))
        conn.execute("INSERT INTO ValidPaths VALUES (3, ?, NULL)", (c,))
        conn.execute("INSERT INTO ValidPaths VALUES (4, ?, NULL)", (d,))
        conn.execute("INSERT INTO Refs VALUES (1, 2)")
        conn.execute("INSERT INTO Refs VALUES (2, 3)")
        conn.execute("INSERT INTO Refs VALUES (4, 2)")


def test_closure_query_matches_the_oracle(tmp_path: Path) -> None:
    """The CTE and the Python walk agree on references, derivers, and both.

    From `A`: `B` and `C` by references, `D` as the deriver, and `B` again
    as the deriver's reference. Seeding `D` alone must also pull `B` and `C`
    but never `A`: referrers are not references.
    """
    db = tmp_path / "db.sqlite"
    _tiny_db(db)
    a = "/fake/store/00000000000000000000000000000001-a"
    b = "/fake/store/00000000000000000000000000000002-b"
    c = "/fake/store/00000000000000000000000000000003-c"
    d = "/fake/store/00000000000000000000000000000004-d"
    refs = {a: {b}, b: {c}, d: {b}}
    derivers: dict[str, str | None] = {a: d}

    assert query_live_set(SqliteDatabase(db), {a}) == _reference_bfs({a}, refs, derivers) == {a, b, c, d}
    assert query_live_set(SqliteDatabase(db), {d}) == _reference_bfs({d}, refs, derivers) == {b, c, d}


def test_refresh_roots_reports_dirtiness(tmp_path: Path) -> None:
    state, _proc, auto, _paths = _layout(tmp_path)
    db = tmp_path / "db.sqlite"
    _tiny_db(db)

    assert refresh_roots(SqliteDatabase(db), walk_stable(state, str(tmp_path / "store"), host_root=None)) is True
    assert refresh_roots(SqliteDatabase(db), walk_stable(state, str(tmp_path / "store"), host_root=None)) is False

    (auto / "direct").unlink()
    assert refresh_roots(SqliteDatabase(db), walk_stable(state, str(tmp_path / "store"), host_root=None)) is True
    with closing(sqlite3.connect(db)) as conn:
        # Three, not four: the indirect link folds into its intermediate's
        # row, so `direct`, `nested` and the profile remain.
        assert conn.execute(f"SELECT COUNT(*) FROM {LIVENESS_ROOT_TABLE}").fetchone()[0] == 3


def test_snapshot_round_trips_and_replaces(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite"
    _tiny_db(db)
    a = "/fake/store/00000000000000000000000000000001-a"
    b = "/fake/store/00000000000000000000000000000002-b"
    c = "/fake/store/00000000000000000000000000000003-c"

    assert read_snapshot(SqliteDatabase(db)) is None
    write_snapshot(SqliteDatabase(db), {a, b}, 7)
    assert read_snapshot(SqliteDatabase(db)) == ({a, b}, 7)
    write_snapshot(SqliteDatabase(db), {b, c}, 9)
    assert read_snapshot(SqliteDatabase(db)) == ({b, c}, 9)
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute(f"SELECT COUNT(*) FROM {LIVENESS_TABLE}").fetchone()[0] == 2


def test_snapshot_writes_only_what_changed(tmp_path: Path) -> None:
    """A path that stays keeps its row: its stamp is still the epoch it joined at."""
    db = tmp_path / "db.sqlite"
    _tiny_db(db)
    a = "/fake/store/00000000000000000000000000000001-a"
    b = "/fake/store/00000000000000000000000000000002-b"
    c = "/fake/store/00000000000000000000000000000003-c"

    write_snapshot(SqliteDatabase(db), {a, b}, 7)
    write_snapshot(SqliteDatabase(db), {b, c}, 9)
    write_snapshot(SqliteDatabase(db), {b, c}, 11)

    with closing(sqlite3.connect(db)) as conn:
        rows = dict(conn.execute(f"SELECT path, epoch FROM {LIVENESS_TABLE}").fetchall())
    assert rows == {b: 7, c: 9}


def test_live_locked_temp_file_seeds_and_survives(tmp_path: Path) -> None:
    """A lock held by a living process is a live root, and the file stays.

    The reaper only unlinks what it can lock (`gc.cc:193`); a refused lock
    is a living owner. The pid in the name is arbitrary -- only the lock
    speaks.

    Perturbation: unlink after a refused lock and the file vanishes here.
    """
    state = tmp_path / "state"
    (state / "temproots").mkdir(parents=True)
    target = f"{tmp_path}/store/{HASH_A}-a"
    with live_temp_root(state, "4242", f"{target}\x00".encode()):
        roots: set[str] = set()
        assert _walk_temp_roots(state, roots) == 0
        assert roots == {target}
        assert (state / "temproots" / "4242").exists()


def test_dead_unlocked_temp_file_reaped_and_unseeded(tmp_path: Path) -> None:
    """No lock means the owner is dead: unlink, mark, seed nothing.

    Exact replication of `findTempRoots` (`gc.cc:193`). The dead paths must
    not seed -- that is what clears the only-tracker transients, instead of
    carrying them until Nix's next trace.

    Perturbation: seed before locking and the dead path stays in the set.
    """
    state = tmp_path / "state"
    temp = state / "temproots"
    temp.mkdir(parents=True)
    stale = temp / "4243"
    stale.write_bytes(f"{tmp_path}/store/{HASH_B}-b\x00".encode())  # noqa: ASYNC240 -- test setup
    roots: set[str] = set()
    assert _walk_temp_roots(state, roots) == 1
    assert roots == set()
    assert not stale.exists()


def test_dotfiles_and_foreign_names_are_left_alone(tmp_path: Path) -> None:
    """Keepalive files and non-protocol names are neither read nor reaped.

    Nix skips dotfiles (`gc.cc:166`); a name no process file carries is not
    ours to judge. Both are unlocked, so a lock-only rule would reap them --
    the protocol check is what spares them.

    Perturbation: drop the name check and both files vanish here.
    """
    state = tmp_path / "state"
    temp = state / "temproots"
    temp.mkdir(parents=True)
    keep = temp / ".keep"
    keep.write_bytes(b"/store/dead\x00")  # noqa: ASYNC240 -- test setup
    foreign = temp / "README"
    foreign.write_bytes(b"/store/dead\x00")  # noqa: ASYNC240 -- test setup
    roots: set[str] = set()
    assert _walk_temp_roots(state, roots) == 0
    assert roots == set()
    assert keep.exists() and foreign.exists()


def test_swapped_name_is_neither_seeded_nor_unlinked(tmp_path: Path) -> None:
    """A name recreated after the open belongs to someone new.

    A racing owner recreates the name between open and lock; Nix's own pass
    can unlink that fresh file here. The device/inode check sees the swap
    and touches neither -- the next pass reads the new file, whose living
    owner holds its lock, fresh.

    Perturbation: drop the check and the new file is gone.
    """
    temp = tmp_path / "state" / "temproots"
    temp.mkdir(parents=True)
    stale = temp / "4244"
    stale.write_bytes(b"/store/dead\x00")  # noqa: ASYNC240 -- test setup
    fd = os.open(stale, os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        # Same-process locks never conflict: acquiring here is exactly what
        # a dead owner looks like to the reaper.
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        live = tmp_path / "fresh"
        live.write_bytes(b"/store/live\x00")  # noqa: ASYNC240 -- test setup
        os.replace(live, stale)
        roots: set[str] = set()
        assert _seed_or_reap_temp_file(fd, str(stale), roots) is False
        assert roots == set()
        assert stale.read_bytes() == b"/store/live\x00"  # noqa: ASYNC240 -- test assertion
    finally:
        os.close(fd)


def test_label_roots_names_each_shape(tmp_path: Path) -> None:
    """Links by kind and path, temp files by owner, processes as one `proc`.

    A root is a label on a seed set: the report closes each one, so the
    walk only names direct targets. The indirect link labels its
    intermediate, like `walk_stable` attributes it, and the temp file
    needs its living owner, like every other temp test.
    """
    state, proc, _auto, paths = _layout(tmp_path)
    content = f"{paths['b']}\x00{paths['d']}\x00".encode()
    with live_temp_root(state, "999", content):
        roots = label_roots(state, str(tmp_path / "store"), proc, host_root=None)

    by_label = {root.label: root.seeds for root in roots}
    assert by_label["gcroot:gcroots/auto/direct"] == {paths["a"]}
    assert by_label["gcroot:gcroots/auto/sub/nested"] == {paths["b"]}
    assert by_label["gcroot:gcroots/auto/rel-target"] == {paths["c"]}
    assert by_label["profile:profiles/profile"] == {paths["a"]}
    assert by_label["temproot:999"] == {paths["b"], paths["d"]}
    assert by_label["proc:kernel"] == {f"{paths['c']}-modprobe"}
    # The fixture's process has no `stat`, as one that ended meanwhile: its paths still count.
    assert {f"{paths['c']}-prog", paths["a"]} <= by_label["proc:other"]
    link = os.lstat(state / "gcroots" / "auto" / "direct")  # noqa: ASYNC240 -- test assertion
    since = {root.label: root.since for root in roots}
    assert since["gcroot:gcroots/auto/direct"] == int(link.st_mtime)


@pytest.mark.parametrize(
    ("name", "group"),
    [
        ("profiles/system-12-link", "system generations"),
        ("/run/current-system", "running system"),
        ("/run/booted-system", "running system"),
        ("profiles/per-user/u/profile-3-link", "profile profiles/per-user/u/profile"),
        (
            "/home/u/.local/state/nix/profiles/home-manager-9-link",
            "profile /home/u/.local/state/nix/profiles/home-manager",
        ),
        ("/home/u/code/result", "result links"),
        ("/home/u/code/result-dev", "result links"),
        ("/home/u/code/.direnv/nix-profile-abc", "direnv"),
        ("/home/u/results.d/tool", "other links"),
        ("gcroots/auto/abc", "other links"),
    ],
)
def test_a_link_goes_with_its_kind(name: str, group: str) -> None:
    assert link_group(name) == group


@pytest.mark.parametrize(
    ("globs", "older_than", "taken"),
    [
        ([], None, set()),
        (["*/result"], None, {"old", "new", "undated"}),
        (["gcroot:/home/old/*"], None, {"old"}),
        (["/home/new/result", "/home/old/result"], None, {"old", "new"}),
        ([], 500, {"old", "profile"}),
        (["*/result"], 500, {"old"}),
    ],
)
def test_a_what_if_takes_the_roots_it_names(globs: list[str], older_than: int | None, taken: set[str]) -> None:
    """A root with no known age is never old: the answer must not promise its bytes."""
    roots = {
        name: LabeledRoot(label, "", frozenset(), since)
        for name, label, since in (
            ("old", "gcroot:/home/old/result", 1000),
            ("new", "gcroot:/home/new/result", 1900),
            ("undated", "gcroot:/home/undated/result", None),
            ("profile", "profile:profiles/system-1-link", 1000),
        )
    }
    assert {name for name, root in roots.items() if matches(root, globs, older_than, 2000)} == taken


def test_label_roots_labels_an_escaped_intermediate(tmp_path: Path) -> None:
    """An indirect root through a link outside the state dir keeps its absolute name.

    `walk_stable` attributes the intermediate (`gc.cc:275`), and an
    indirect root can name a link anywhere: a home-directory binary
    registered `--indirect` resolves through a symlink outside the state
    dir. The label falls back to the absolute path instead of killing the
    whole report, which is what `relative_to` unconditionally would do to
    it on a real machine.

    Perturbation: label by relative path unconditionally and this raises.
    """
    state = tmp_path / "state"
    (state / "gcroots" / "auto").mkdir(parents=True)
    (state / "profiles").mkdir(parents=True)
    (state / "temproots").mkdir(parents=True)
    store = tmp_path / "store"
    store.mkdir()
    target = store / f"{HASH_A}-a"
    target.write_text("x")  # noqa: ASYNC240 -- test setup
    outside = tmp_path / "bin"
    outside.mkdir()
    (outside / "tool").symlink_to(target)
    (state / "gcroots" / "auto" / "ind").symlink_to(outside / "tool")

    labeled = [(root.label, root.seeds) for root in label_roots(state, str(store), tmp_path / "nproc", host_root=None)]

    assert labeled == [(f"gcroot:{outside / 'tool'}", {str(target)})]


def test_a_target_inside_a_store_path_roots_that_store_path(tmp_path: Path) -> None:
    """`toStorePath(target).first`: a program at `<path>/bin/prog` roots `<path>`.

    `local-gc.cc:155` reduces every runtime root this way, and `gc.cc:220`
    every gcroot. The closure query matches whole store paths, so a target
    with its subpath rooted nothing, and a running program's own package
    was planned for deletion. nixidae/nixidae#1003.
    """
    state, proc, auto, paths = _layout(tmp_path)
    store = str(tmp_path / "store")
    (proc / "123" / "exe").unlink()
    (proc / "123" / "exe").symlink_to(f"{paths['d']}/bin/prog")
    (auto / "into").symlink_to(f"{paths['b']}/share/doc")

    assert paths["d"] in walk_volatile(state, store, proc)
    assert walk_stable(state, store, host_root=None)[str(auto / "into")][0] == paths["b"]


def test_pynixd_own_temp_roots_files_seed_the_walk(tmp_path: Path) -> None:
    """`findTempRoots` reads every file but a dotfile (`gc.cc:166`).

    pynixd names its own files `pynixd-<pid>-<n>` (`temp_roots.py`), and
    the walk kept pid names only, so a root a client asked pynixd for never
    reached the plan. nixidae/nixidae#1007.
    """
    state, proc, _auto, paths = _layout(tmp_path)
    with live_temp_root(state, "pynixd-4242-1", f"{paths['d']}\x00".encode()):
        assert paths["d"] in walk_volatile(state, str(tmp_path / "store"), proc)


# An absolute path no test machine has, so a walk that reads it in its own
# namespace finds nothing there.
ON_HOST = "/pynixd-host-root-test"


def _host(tmp_path: Path) -> tuple[Path, Path, Path, Path]:
    """`(state, store, host, system)`: a host root whose `/run/current-system` names *system*."""
    state = tmp_path / "state"
    (state / "gcroots" / "auto").mkdir(parents=True)
    store = tmp_path / "store"
    system = store / f"{HASH_A}-system"
    system.mkdir(parents=True)
    host = tmp_path / "host"
    (host / "run").mkdir(parents=True)
    (host / "run" / "current-system").symlink_to(system)
    (host / ON_HOST.lstrip("/")).mkdir()
    return state, store, host, system


def test_host_root_reads_an_absolute_outside_target_under_it(tmp_path: Path) -> None:
    """A pod collecting the host's store reads `/run/booted-system` under the host root.

    In the pod's own namespace the link names nothing, so the host's system
    closure read as dead. The label stays the host path, to diff against the
    host's `--print-roots`. nixidae/nixidae#1684.
    Perturbation: read the intermediate without the host root and this fails.
    """
    state, store, host, system = _host(tmp_path)
    (host / ON_HOST.lstrip("/") / "booted-system").symlink_to(system)
    (state / "gcroots" / "booted-system").symlink_to(f"{ON_HOST}/booted-system")

    assert walk_stable(state, str(store), host_root=None) == {}
    assert walk_stable(state, str(store), host_root=host) == {
        f"{ON_HOST}/booted-system": (str(system), "gcroot"),
    }


def test_host_root_reads_a_relative_outside_target_under_it(tmp_path: Path) -> None:
    """`gcroots/auto/x -> ../../../../home/u/result`: made absolute against the link, then read on the host.

    Perturbation: read only absolute targets under the host root and this fails.
    """
    state, store, host, _system = _host(tmp_path)
    result = store / f"{HASH_B}-result"
    result.mkdir()
    (host / ON_HOST.lstrip("/") / "result").symlink_to(result)
    link = state / "gcroots" / "auto" / "x"
    ups = "../" * len(link.parent.parts)
    link.symlink_to(f"{ups}{ON_HOST.lstrip('/')}/result")

    assert walk_stable(state, str(store), host_root=None) == {}
    assert walk_stable(state, str(store), host_root=host) == {
        f"{ON_HOST}/result": (str(result), "gcroot"),
    }


def test_host_root_keeps_an_auto_link_whose_target_is_on_the_host(tmp_path: Path) -> None:
    """The stale pass looks for an automatic root's target under the host root, and unlinks only what is gone there.

    Without it, the pod saw no `/run/nixkube-switch` and unlinked the host's
    root for good, on every pass, print-only ones included.
    Perturbation: drop the host root from the `lexists` and `kept` goes.
    """
    state, store, host, _system = _host(tmp_path)
    (host / ON_HOST.lstrip("/") / "switch").symlink_to(store / f"{HASH_C}-switch")
    auto = state / "gcroots" / "auto"
    (auto / "kept").symlink_to(f"{ON_HOST}/switch")
    (auto / "gone").symlink_to(f"{ON_HOST}/nothing")

    removed = unlink_stale_auto_roots(state, str(store), host_root=host)

    assert removed == [(str(auto / "gone"), f"{ON_HOST}/nothing")]
    assert sorted(path.name for path in auto.iterdir()) == ["kept"]


@pytest.mark.parametrize("shape", ["no-link", "outside-store", "missing-path"])
def test_a_host_root_without_the_host_system_refuses_every_walk(tmp_path: Path, shape: str) -> None:
    """A wrong host root fails no read: every outside root dangles, so the gate must raise.

    Perturbation: remove `check_host_root` from `walk_stable` or from
    `unlink_stale_auto_roots` and the matching assertion fails.
    """
    state, store, host, system = _host(tmp_path)
    current = host / "run" / "current-system"
    current.unlink()
    if shape == "outside-store":
        current.symlink_to(tmp_path)
    elif shape == "missing-path":
        current.symlink_to(store / f"{HASH_D}-gone")
    auto = state / "gcroots" / "auto"
    (auto / "on-host").symlink_to(f"{ON_HOST}/switch")
    (auto / "direct").symlink_to(system)

    with pytest.raises(HostRootError):
        walk_stable(state, str(store), host_root=host)
    with pytest.raises(HostRootError):
        unlink_stale_auto_roots(state, str(store), host_root=host)
    assert sorted(path.name for path in auto.iterdir()) == ["direct", "on-host"]


@pytest.mark.parametrize(
    "fields",
    [
        {"store_path": "/var/lib/other"},
        {"store_dir": "/opt/store", "state_dir": "/opt/state", "log_dir": "/opt/log"},
        {"roots_host_root": "host"},
    ],
)
def test_roots_host_root_takes_only_the_store_at_root(fields: dict[str, str]) -> None:
    """A relative root target resolves against the link's path, which is the host's only for a store at `/`.

    Perturbation: drop the store check in `_check_the_two_shapes` and the first two cases pass the spec.
    """
    with pytest.raises(ValidationError, match="roots_host_root"):
        LocalSocketStoreSpec.model_validate({"roots_host_root": "/host", "managed": True, **fields})
    spec = LocalSocketStoreSpec.model_validate({"roots_host_root": "/host", "managed": True})
    assert spec.layout().host_root is not None


def _outside_root(tmp_path: Path) -> tuple[Path, Path, Path]:
    """`gcroots/auto/x` points to `home/result`, a link into the store: the state directory, the link, `home/result`."""
    state = tmp_path / "state"
    (state / "gcroots" / "auto").mkdir(parents=True)
    (state / "profiles").mkdir()
    (tmp_path / "home").mkdir()
    result = tmp_path / "home" / "result"
    result.symlink_to(f"/nix/store/{'0' * 32}-hello")
    link = state / "gcroots" / "auto" / "x"
    link.symlink_to(result)
    return state, link, result


@pytest.mark.parametrize("code", [errno.ESTALE, errno.EIO, errno.ENOTCONN, errno.ELOOP])
def test_a_root_on_a_mount_that_fails_ends_the_walk_and_keeps_its_link(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    """A home on a dead NFS or FUSE mount read as gone: its link went, and its closure was deleted. Nix raises."""
    state, link, result = _outside_root(tmp_path)
    assert walk_stable(state, "/nix/store", host_root=None) == {str(result): (f"/nix/store/{'0' * 32}-hello", "gcroot")}
    lstat = os.lstat

    def fails(path: str | Path, **kwargs: Any) -> os.stat_result:
        if str(path) == str(result):
            raise OSError(code, os.strerror(code))
        return lstat(path, **kwargs)

    monkeypatch.setattr(os, "lstat", fails)
    for walk in (walk_stable, unlink_stale_auto_roots):
        with pytest.raises(OSError, match=re.escape(os.strerror(code))):
            walk(state, "/nix/store", host_root=None)
    monkeypatch.undo()
    assert link.is_symlink()


def test_a_root_that_may_not_be_read_keeps_its_link_and_is_named(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`gc.cc:291`: a root-squashed home answers EACCES. Nix says so and walks on."""
    state, link, result = _outside_root(tmp_path)
    lstat = os.lstat

    def fails(path: str | Path, **kwargs: Any) -> os.stat_result:
        if str(path) == str(result):
            raise PermissionError(errno.EACCES, "Permission denied")
        return lstat(path, **kwargs)

    monkeypatch.setattr(os, "lstat", fails)
    unreadable: list[str] = []
    assert walk_stable(state, "/nix/store", unreadable, host_root=None) == {}
    assert unreadable == [str(link)]
    assert unlink_stale_auto_roots(state, "/nix/store", host_root=None) == []
    monkeypatch.undo()
    assert link.is_symlink()


def test_the_mirror_names_a_root_it_may_not_read_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The hourly pass plans from the mirror, and the root holds nothing there: the log is the only word of it.

    The state directory has no `profiles`, which is no root to name.
    """
    state, link, result = _outside_root(tmp_path)
    (state / "profiles").rmdir()
    db = tmp_path / "db.sqlite"
    _tiny_db(db)
    lstat = os.lstat

    def fails(path: str | Path, **kwargs: Any) -> os.stat_result:
        if str(path) == str(result):
            raise PermissionError(errno.EACCES, "Permission denied")
        return lstat(path, **kwargs)

    tracker = RootsTracker(state, "/nix/store", SqliteDatabase(db), tmp_path / "proc", host_root=None)
    with structlog.testing.capture_logs() as logs:
        tracker.refresh()
        assert logs == []
        monkeypatch.setattr(os, "lstat", fails)
        tracker.refresh()
        tracker.refresh()
    assert [(entry["event"], entry["roots"]) for entry in logs] == [("gc_root_unreadable", [str(link)])]


@pytest.mark.parametrize("gone", ["result", "home"])
def test_a_root_whose_target_is_gone_goes_without_a_word(tmp_path: Path, gone: str) -> None:
    """ENOENT, and ENOTDIR once a file stands where the directory was."""
    state, link, result = _outside_root(tmp_path)
    result.unlink()
    if gone == "home":
        result.parent.rmdir()
        result.parent.write_text("a file")
    unreadable: list[str] = []
    assert walk_stable(state, "/nix/store", unreadable, host_root=None) == {}
    assert unreadable == []
    assert unlink_stale_auto_roots(state, "/nix/store", host_root=None) == [(str(link), str(result))]
    assert not link.is_symlink()


def test_roots_nested_past_the_recursion_limit_are_found(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Each user owns a directory under `per-user`: one nested deep enough failed every collection."""
    state = tmp_path / "s"
    deep = state / "gcroots" / "auto"
    deep.mkdir(parents=True)
    (state / "profiles").mkdir()
    monkeypatch.chdir(deep)
    for _ in range(1100):
        os.mkdir("d")
        os.chdir("d")
    os.symlink(f"/nix/store/{'0' * 32}-hello", "root")
    os.symlink("/nowhere/at/all", "stale")
    os.chdir(tmp_path)

    assert [target for target, _kind in walk_stable(state, "/nix/store", host_root=None).values()] == [
        f"/nix/store/{'0' * 32}-hello"
    ]
    assert [target for _link, target in unlink_stale_auto_roots(state, "/nix/store", host_root=None)] == [
        "/nowhere/at/all"
    ]
