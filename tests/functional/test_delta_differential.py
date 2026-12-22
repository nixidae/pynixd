"""A copy by delta gives the same path as a copy by NAR, for generated trees, pushed and pulled.

``docs/design/delta-transfer.md``; nixidae/nixidae#1976. Each example draws a small pool of file contents, the empty
file among them, and two trees whose files take their contents from it. The base tree goes to the receiver as a NAR,
so its files are hits in the receiver's ``.links``; the next tree then goes by delta. A content in both trees is a
hit, one only in the next tree a miss, and a content that two files share is a duplicate digest. The trees hold
executables, symlinks, empty directories, and sometimes a single file as the root.

The NAR of the next tree in the receiver must equal the NAR in the source, and no delta may fall back: a fallback
sends the NAR, so it would hide a delta that broke.
"""

from __future__ import annotations

import contextlib
import itertools
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import anyio
import anyio.from_thread
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis.database import DirectoryBasedExampleDatabase
from prometheus_client import REGISTRY

from pynixd.store.delta_route import delta_route
from pynixd.store.transfer import stream_paths_store_to_store
from pynixd_store.store_path import StorePath
from tests.conftest import NIX_BIN, run_subproc
from tests.functional._delta import client, nar, pynixd

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pynixd.store.base import Store
    from pynixd.store.daemon import DaemonStore
    from pynixd.store.engine_store import EngineStore

NEVER: int = 1 << 62
"""A delta threshold no NAR reaches: the NAR route."""

EXAMPLE_TIMEOUT: float = 120


def _database() -> DirectoryBasedExampleDatabase | None:
    # A shrunk failure outlives the guest only under `/artifacts`.
    logs = os.environ.get("PYNIXD_TEST_LOG_DIR")
    return None if logs is None else DirectoryBasedExampleDatabase(Path(logs) / "hypothesis-delta")


_SLOW = [HealthCheck.too_slow, HealthCheck.function_scoped_fixture]
STANDARD = settings(max_examples=6, derandomize=True, database=None, deadline=None, suppress_health_check=_SLOW)
EXTENDED = settings(max_examples=250, database=_database(), deadline=None, suppress_health_check=_SLOW)


@dataclass(frozen=True)
class File:
    content: int
    executable: bool


@dataclass(frozen=True)
class Link:
    target: str


@dataclass(frozen=True)
class Directory:
    entries: dict[str, File | Link | Directory]


type Node = File | Link | Directory

_names = st.text(alphabet="abcdef-_.0123", min_size=1, max_size=6).filter(lambda name: name not in {".", ".."})


def _nodes(pool_size: int) -> st.SearchStrategy[Node]:
    files = st.builds(File, content=st.integers(0, pool_size - 1), executable=st.booleans())
    links = st.builds(Link, target=st.one_of(_names, st.just("../x"), st.just("sub/deeper")))
    return st.recursive(
        st.one_of(files, links),
        lambda children: st.builds(Directory, entries=st.dictionaries(_names, children, max_size=5)),
        max_leaves=12,
    )


@dataclass(frozen=True)
class Example:
    pool: list[bytes]
    base: Node
    next: Node


@st.composite
def examples(draw: st.DrawFn) -> Example:
    pool = [b"", *draw(st.lists(st.binary(min_size=1, max_size=3000), min_size=1, max_size=5))]
    roots = st.one_of(
        st.builds(Directory, entries=st.dictionaries(_names, _nodes(len(pool)), max_size=6)),
        st.builds(File, content=st.integers(0, len(pool) - 1), executable=st.booleans()),
    )
    return Example(pool=pool, base=draw(roots), next=draw(roots))


def _write(node: Node, at: Path, pool: list[bytes]) -> None:
    match node:
        case File(content=content, executable=executable):
            at.write_bytes(pool[content])
            at.chmod(0o755 if executable else 0o644)
        case Link(target=target):
            at.symlink_to(target)
        case Directory(entries=entries):
            at.mkdir()
            for name, child in entries.items():
                _write(child, at / name, pool)


@dataclass
class _Pair:
    """Two pynixd stores that optimise, ``a`` the source of each copy and ``b`` the destination, with a client of
    each."""

    base: Path
    a: EngineStore
    b: EngineStore
    a_socket: Path
    a_peer: DaemonStore
    b_peer: DaemonStore


@contextlib.asynccontextmanager
async def _pair(base: Path) -> AsyncIterator[_Pair]:
    async with (
        pynixd(base, "a", optimise=True) as (a, a_socket),
        pynixd(base, "b", optimise=True) as (b, b_socket),
        client(a_socket, base / "a") as a_peer,
        client(b_socket, base / "b") as b_peer,
    ):
        yield _Pair(base, a, b, a_socket, a_peer, b_peer)


def _sample(name: str, label: str) -> float:
    return REGISTRY.get_sample_value(name, {"store_id": label, "direction": "out"}) or 0.0


_counter = itertools.count()


async def _add(pair: _Pair, tree: Path) -> str:
    """*tree* added to store ``a`` through its pynixd."""
    _rc, out, _err, _both = await run_subproc(
        [NIX_BIN, "store", "add", "--store", f"unix://{pair.a_socket}?root={pair.base / 'a'}", tree]
    )
    return out.strip()


async def _one(pair: _Pair, way: Literal["push", "pull"], example: Example) -> None:
    # A sync test has no `--async-test-timeout`: each example gets its own bound.
    with anyio.fail_after(EXAMPLE_TIMEOUT):
        await _copied(pair, way, example)


async def _copied(pair: _Pair, way: Literal["push", "pull"], example: Example) -> None:
    number = next(_counter)
    work = pair.base / f"example-{number}"
    work.mkdir()
    _write(example.base, work / "base", example.pool)
    # The name makes each example's path new to the receiver, so every example takes the delta route. Equal trees
    # under one name would be one path, and the receiver would already hold it.
    _write(example.next, work / f"next-{number}", example.pool)
    base = await _add(pair, work / "base")
    following = await _add(pair, work / f"next-{number}")
    src: Store
    dst: Store
    src, dst = (pair.a, pair.b_peer) if way == "push" else (pair.a_peer, pair.b)
    assert delta_route(src, dst) is not None
    assert not await pair.b.engine.is_valid_path_uncached(following)
    await stream_paths_store_to_store(src, dst, [StorePath(path=base)], delta_min_nar_size=NEVER)

    label = f"{way}-{number}"
    await stream_paths_store_to_store(
        src, dst, [StorePath(path=following)], peer_store_id=label, direction="out", delta_min_nar_size=0
    )
    assert _sample("pynixd_store_delta_fallbacks_total", label) == 0
    sent = _sample("pynixd_store_delta_nar_bytes_total", label)
    assert sent == len(nar(pair.base / "a", following))
    assert nar(pair.base / "b", following) == nar(pair.base / "a", following)
    assert not list(pair.b.engine.layout.real_store_dir.glob("tmp-*"))


def _run(tmp_path: Path, way: Literal["push", "pull"], run: settings) -> None:
    # Sync, with the pair behind a portal: hypothesis calls the test once per example, and one pair of pynixds
    # serves every example. A pair per example would start two servers each time.
    with (
        anyio.from_thread.start_blocking_portal("asyncio", {"use_uvloop": True}) as portal,
        portal.wrap_async_context_manager(_pair(tmp_path)) as pair,
    ):

        @run
        @given(example=examples())
        def check(example: Example) -> None:
            portal.call(_one, pair, way, example)

        check()


@pytest.mark.parametrize("way", ["push", "pull"])
def test_a_delta_gives_the_nar_of_the_nar_route_sample(tmp_path: Path, way: Literal["push", "pull"]) -> None:
    _run(tmp_path, way, STANDARD)


@pytest.mark.extended
@pytest.mark.parametrize("way", ["push", "pull"])
def test_a_delta_gives_the_nar_of_the_nar_route(tmp_path: Path, way: Literal["push", "pull"]) -> None:
    _run(tmp_path, way, EXTENDED)
