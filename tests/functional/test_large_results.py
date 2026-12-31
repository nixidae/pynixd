"""A new machine of a pool takes a large result from the bucket, where an earlier machine put it. ``docs/design/cache-in-a-bucket.md``."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING
from urllib.parse import quote

import anyio
import asyncssh
import botocore.session
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.protocol import GCAction, Verbosity
from pynixd import Server, housekeeping, pool_store_writer
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.psi import HousekeepingState
from pynixd.store import SSHSubprocessStore
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store.collect import GCOptions, GCSettings
from pynixd_store.store_path import StorePath
from tests._conftest.nix_config import for_test_store
from tests._conftest.s3_bucket import s3_bucket
from tests.conftest import CLIENT_BIN, NIX_BIN, STORE_PREFIX, make_test_spec, rmtree_robust, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable
    from pathlib import Path

    from tests._conftest.s3_bucket import S3Server

LARGE = 1_000_000
MACHINE = StoreId("machine")

EXPRESSION = """
let
  # Only the build reads it, so only a machine that builds gets it.
  source = builtins.toFile "large-source" "source %(now)s\\n";
  # The large result refers to it, and no cache has it: a machine takes the large result only with it.
  tool = derivation {
    name = "large-tool"; system = builtins.currentSystem; builder = "/bin/sh";
    args = [ "-c" "echo tool %(now)s > $out" ];
  };
in
derivation {
  name = "large"; system = builtins.currentSystem; builder = "/bin/sh";
  args = [ "-c" ": %(edit)s; read -r line < ${source}; x=0123456789abcdef; for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16; do x=$x$x; done; echo ${tool} $x > $out" ];
}
"""


def _root(name: str) -> Path:
    return STORE_PREFIX / f"large-results-{name}"


def _store(name: str, *, bucket: dict[str, object] | None = None) -> LocalEngineStore:
    root = _root(name)
    rmtree_robust(root)
    root.mkdir(parents=True)
    plugins = [] if bucket is None else [{"kind": "impure-cache", "bucket": bucket}]
    return LocalEngineStore(
        make_test_spec(
            store_id=name,
            store_path=root,
            no_probe=True,
            no_schedule=bucket is None,
            managed=True,
            # A path of the bucket has no signature.
            nix_config=for_test_store(substituters=(), require_sigs=bucket is not None),
            derivation_plugins=plugins,
        )
    )


async def _forget(store: LocalEngineStore, path: str) -> None:
    async def report(_level: Verbosity, _text: str) -> None:
        pass

    options = GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({path}), ignore_liveness=True)
    await store.engine.collect_garbage(options, settings=GCSettings(), report=report)


async def _named(store: LocalEngineStore) -> set[str]:
    return {str(path)[44:] for path in await store.query_all_valid_paths()}


class _Pool:
    """A controller, and one machine after the other, each with a new store."""

    def __init__(self, tmp_path: Path, bucket: dict[str, object]) -> None:
        self.tmp_path = tmp_path
        self.bucket = bucket
        self.waits = False
        """Whether the controller lets the machine upload after its answer."""
        self.did = ""
        """What the last machine did then."""
        self.here = _store("here")
        self.now = time.time_ns()
        self.expression = tmp_path / "t.nix"
        self.expression.write_text(EXPRESSION % {"now": self.now, "edit": "one"})
        self.key = asyncssh.generate_private_key("ssh-ed25519")
        self.admins = tmp_path / "admins"
        self.admins.write_bytes(self.key.export_public_key())

    def edit(self) -> None:
        """Change the large derivation, and none of its inputs."""
        self.expression.write_text(EXPRESSION % {"now": self.now, "edit": "two"})

    async def build(
        self, name: str, *, forget: str | None = None, then: Callable[[LocalEngineStore], Awaitable[None]]
    ) -> tuple[str, str]:
        """Build on the new machine *name*, after the controller lost *forget*: the output and the client's log."""
        machine_store = _store(name, bucket=self.bucket)
        self.here = LocalEngineStore(self.here.spec)  # type: ignore[arg-type]  # the spec of `_store`
        read_nar, self.read = self.here.read_nar, list[str]()

        def noted(path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
            self.read.append(str(path)[44:])
            return read_nar(path, nar_size)

        self.here.read_nar = noted  # type: ignore[method-assign]  # what the controller sends to the machine
        sock = self.tmp_path / f"{name}.sock"
        async with Server(
            stores={StoreId("local"): machine_store}, ssh_port=0, http_port=None, ssh_admin_keys=[self.admins]
        ) as machine:
            work = machine.ctx.housekeeping
            if self.waits:
                assert work is not None
                work.allowed = True
                # The machine is busy until the client has its answer and *then* has looked.
                work.build_began()
            spec = SSHSubprocessStoreSpec(
                store_id=MACHINE,
                host="127.0.0.1",
                port=machine.port,
                username=machine.username,
                client_keys=[self.key],
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
                pool="rented",
            )
            remote = SSHSubprocessStore(spec)
            remote.downloads_results = "publish_from" in self.bucket
            async with Server(
                stores={StoreId("local"): self.here, MACHINE: remote}, ssh_port=None, unix_path=sock, http_port=None
            ):
                if forget is not None:
                    await _forget(self.here, forget)
                uri = f"unix://{sock}?root={_root('here')}"
                # The client's own substituters do not take the bucket away from the machine.
                own = ["--option", "substituters", f"file://{self.tmp_path}/no-cache"]
                command = [str(CLIENT_BIN), "build", "--file", str(self.expression), "--store", uri, "--impure", *own]
                _, out, err, _ = await run_subproc([*command, "--no-link", "--print-out-paths", "--print-build-logs"])
                await then(machine_store)
                if self.waits and work is not None:
                    work.build_ended()
                    with anyio.fail_after(30):
                        while work.state is not HousekeepingState.DONE:
                            await anyio.sleep(0.05)
                    self.did = work.said
        return out.strip(), err


def _objects(server: S3Server) -> set[str]:
    s3 = botocore.session.get_session().create_client("s3", endpoint_url=server.endpoint, region_name="us-east-1")
    return {found["Key"] for found in s3.list_objects_v2(Bucket="cache").get("Contents", [])}


@pytest.mark.parametrize("keeps", [True, False], ids=["publish_from", "trees-only"])
async def test_a_new_machine_downloads_what_an_earlier_one_built(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, keeps: bool
) -> None:
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as server:
        url = f"s3://cache/pool?region=us-east-1&addressing-style=path&endpoint={quote(server.endpoint, safe='')}"
        pool = _Pool(tmp_path, {"url": url} | ({"publish_from": LARGE} if keeps else {}))

        async def first(machine: LocalEngineStore) -> None:
            assert {"large", "large-tool", "large-source"} <= await _named(machine)

        out, said = await pool.build("one", then=first)
        assert ("into the bucket of the pool (2 paths" in said) is keeps, said
        hashes = {name.removeprefix("pool/results/") for name in _objects(server) if name.endswith(".narinfo")}
        assert len(hashes) == (2 if keeps else 0), "the large result, and the tool that it refers to"
        assert bool(_objects(server)) is keeps

        content = (_root("one") / out.lstrip("/")).read_text()

        async def second(machine: LocalEngineStore) -> None:
            there = await _named(machine)
            assert {"large", "large-tool"} <= there
            assert ("large-source" in there) is not keeps, "a machine that downloads the result needs no input"
            assert await pool.here.query_valid_paths({StorePath(out)}), "the result came back"

        again, said = await pool.build("two", forget=out, then=second)
        assert again == out
        assert ("downloaded the result" in said) is keeps, said
        assert (_root("two") / out.lstrip("/")).read_text() == content


async def test_a_machine_uploads_after_its_answer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``docs/design/shared-pool-store.md``, "Housekeeping": the client has its result, and then the bucket gets it."""
    monkeypatch.setattr(housekeeping, "START_SECONDS", 0.1)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as server:
        url = f"s3://cache/pool?region=us-east-1&addressing-style=path&endpoint={quote(server.endpoint, safe='')}"
        pool = _Pool(tmp_path, {"url": url, "publish_from": LARGE, "inputs_from": 1})
        pool.waits = True

        async def answered(machine: LocalEngineStore) -> None:
            assert "large" in await _named(machine)
            assert _objects(server) <= {"pool/results/nix-cache-info"}, "the client waited for the upload"

        out, said = await pool.build("one", then=answered)
        assert "bucket of the pool" not in said
        assert "(2 paths" in pool.did
        assert "put 1 inputs" in pool.did
        assert len([name for name in _objects(server) if name.endswith(".narinfo")]) == 3

        async def second(machine: LocalEngineStore) -> None:
            assert {"large", "large-tool"} <= await _named(machine)

        again, said = await pool.build("two", forget=out, then=second)
        assert again == out
        assert "downloaded the result" in said, said


async def test_the_machines_of_a_pool_share_a_managed_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, postgres_conninfo: str
) -> None:
    """``docs/design/shared-pool-store.md``: the client has its answer first, and stock Nix reads the store without another cache."""
    monkeypatch.setattr(housekeeping, "START_SECONDS", 0.1)
    asked = 0

    def login(*_: object, **_options: object) -> Callable[[], Awaitable[str]]:
        async def conninfo() -> str:
            nonlocal asked
            asked += 1
            return postgres_conninfo

        return conninfo

    monkeypatch.setattr(pool_store_writer, "login", login)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as server:
        where = f"region=us-east-1&addressing-style=path&endpoint={quote(server.endpoint, safe='')}"
        catalog = {"host": "db.invalid", "database": "d", "user": "u", "capacity": "1GB"}
        pool = _Pool(
            tmp_path,
            {"url": f"s3://cache/pool?{where}", "publish_from": LARGE, "inputs_from": 1, "catalog": catalog},
        )
        pool.waits = True

        async def answered(machine: LocalEngineStore) -> None:
            assert "large" in await _named(machine)
            assert not [name for name in _objects(server) if name.endswith(".narinfo")], "the client waited"
            assert not asked, "the database woke up during the build"

        out, said = await pool.build("one", then=answered)
        assert "store of the pool" not in said
        # The result, the tool that it refers to, and the source, which only the build read.
        assert "put 3 paths" in pool.did
        assert asked == 1
        kept = {name for name in _objects(server) if not name.endswith("/nix-cache-info")}
        assert {name.split("/")[1] for name in kept} == {"store"}
        assert {"pool/store/housekeeping.json", "pool/store/last-listing"} <= kept

        async def second(machine: LocalEngineStore) -> None:
            assert {"large", "large-tool"} <= await _named(machine)
            assert "large-source" not in await _named(machine)

        again, said = await pool.build("two", forget=out, then=second)
        assert again == out
        assert "downloaded the result" in said, said
        assert asked == 1, "a use of this day is written down already"

        here = _root("nix")
        rmtree_robust(here)
        source = f"s3://cache/pool/store?{where}"
        await run_subproc(
            [str(NIX_BIN), "copy", "--from", source, "--to", f"local?root={here}", "--no-check-sigs", out]
        )
        assert (here / out.lstrip("/")).read_bytes() == (_root("one") / out.lstrip("/")).read_bytes()


async def test_a_new_machine_downloads_the_inputs_that_an_earlier_one_got_from_the_controller(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``docs/design/inputs-in-the-bucket.md``: a content address vouches for the source, and nothing for the tool."""
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as server:
        url = f"s3://cache/pool?region=us-east-1&addressing-style=path&endpoint={quote(server.endpoint, safe='')}"
        pool = _Pool(tmp_path, {"url": url, "publish_from": 1000 * LARGE, "inputs_from": 1})

        async def built(machine: LocalEngineStore) -> None:
            assert {"large", "large-tool", "large-source"} <= await _named(machine)

        _, said = await pool.build("one", then=built)
        assert "large-source" in pool.read, "no cache has it"
        assert "put 1 inputs" in said, said
        assert len([name for name in _objects(server) if name.endswith(".narinfo")]) == 1

        pool.edit()
        _, said = await pool.build("two", then=built)
        assert "large-source" not in pool.read, "the machine has it from the bucket"
        assert "inputs" not in said, said
