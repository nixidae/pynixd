"""A machine of a pool that keeps the trees of ``impure-cache`` in a bucket, without a sandbox and without root."""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.store_path import StorePath
from pynixd.tree_objects import S3Trees
from pynixd_store.builder import impure_cache
from pynixd_store.builder.impure_cache import ImpureCachePlugin, delete_cache
from pynixd_store.builder.plugin import SHARED_TREE, Lasting, PluginBuild
from pynixd_store.builder.tree_bucket import Programs, TreeBucket, tree_directory
from tests._conftest.signed_bucket import signed_bucket

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    import pytest

    from pynixd_store.builder.plugin import SavedTree
    from tests._conftest.signed_bucket import SignedBucket

KEY = "k"
MARK = "PYNIXD_TEST_OF_THE_WORKER"
"""A variable that says which test a worker is of."""


def tree_url(endpoint: str) -> str:
    return f"s3://cache/pool?region=us-east-1&endpoint={endpoint}"


@contextlib.asynccontextmanager
async def tree_bucket_server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncIterator[SignedBucket]:
    # Only root mounts. `tests/root/test_impure_cache.py` has the mount.
    monkeypatch.setattr(impure_cache, "mount_clone", lambda *_, **__: tmp_path)
    monkeypatch.setattr(impure_cache, "unmount", lambda _: None)
    monkeypatch.setenv(MARK, str(tmp_path))
    async with signed_bucket(monkeypatch, tmp_path) as server:
        yield server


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
    async def build(
        self, *, passed: bool = True, synced: bool = False, names: SavedTree = SHARED_TREE, ran: bool = True
    ) -> AsyncIterator[Path]:
        """A build with the key, as ``sandbox_builder.py`` and ``local.py`` run one. *ran*: its sandbox started."""

        async def say(text: str) -> None:
            self.said.append(text)

        directory = tree_directory(KEY, names.to)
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
                tree=names,
            )
            async with ImpureCachePlugin(self.root, self.trees).prepare(build):
                yield self.root / directory / "tree"
            assert delete_cache(self.root, directory) is None, "the lock lasts until the save"
            lasting.passed = passed
            lasting.failed = ran and not passed

    async def deleted(self) -> None:
        """The old tree is gone, while the build runs. Another process deletes it, and nothing says when it is done."""
        with anyio.fail_after(10):
            while any(name.startswith(".deleting-") for name in self.left()):
                await anyio.sleep(0.02)

    def left(self) -> list[str]:
        """What is beside the tree and its lock."""
        return sorted(p.name for p in self.root.iterdir() if p.name not in {KEY, f"{KEY}.lock", ".mounts"})


def machine_at(tmp_path: Path, name: str, endpoint: str) -> Machine:
    root = tmp_path / name
    root.mkdir()
    return Machine(root, TreeBucket(S3Trees(tree_url(endpoint)), Programs.found()))
