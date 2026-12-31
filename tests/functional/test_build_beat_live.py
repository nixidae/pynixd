"""The beat of a build between two pynixds over ssh-ng, and what its end does (``docs/design/liveness.md``, parts A and B)."""

from __future__ import annotations

import itertools
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.constants import FEATURE_PYNIXD_BUILD_BEAT
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.logs import BEAT_ACTIVITY
from pynixd import Server, build_beat, wire
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.connection import Connection
from pynixd.handlers import build_derivation
from pynixd.proxy import DaemonProxy
from pynixd.store import SSHSubprocessStore, local_store_for
from tests._conftest.invariants import Invariant
from tests._conftest.nix_config import for_test_store
from tests._conftest.shapes import Shape, expression, said
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

    from pynixd.store.served import ServedLocalStore

BEAT = 0.05
SILENCE = 1.0
BUILDER = StoreId("builder-b")
CUT_OFF = pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason="the builder never answers, so the session is cut off")
#: Seconds with no output, in a shell with no `sleep`.
QUIET = "i=0; while [ $i -lt 400000 ]; do i=$((i+1)); done; echo quiet > $out"


@asynccontextmanager
async def _central_and_builder(tmp_path: Path) -> AsyncIterator[tuple[Server, ServedLocalStore, str]]:
    """Central, which builds nothing itself, its store, and its URI; its only builder is another pynixd over SSH."""
    ssh_key = asyncssh.generate_private_key("ssh-ed25519")
    admin_keys = tmp_path / "admin_keys"
    admin_keys.write_bytes(ssh_key.export_public_key())  # noqa: ASYNC240 -- test setup
    config = for_test_store(substituters=(), experimental_features=("ca-derivations",))
    served, builds = (
        local_store_for(make_test_spec(store_id=name, store_path=tmp_path / name, no_probe=True, nix_config=config))
        for name in ("local", "b-local")
    )
    async with Server(
        stores={StoreId("local"): builds}, ssh_port=0, http_port=None, ssh_admin_keys=[admin_keys]
    ) as builder:
        remote = SSHSubprocessStore(
            SSHSubprocessStoreSpec(
                store_id=BUILDER,
                host="127.0.0.1",
                port=builder.port,
                username=builder.username,
                client_keys=[ssh_key],
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
            )
        )
        # Not `tmp_path`: a unix socket path holds at most 107 bytes.
        with tempfile.TemporaryDirectory(prefix="pynixd-beat-") as directory:
            sock = Path(directory) / "sock"
            async with Server(
                stores={StoreId("local"): served, BUILDER: remote}, unix_path=sock, ssh_port=None, http_port=None
            ) as central:
                scheduler = central.ctx.scheduler
                assert scheduler is not None
                scheduler.executor.remote.beat_silence = SILENCE
                yield central, served, f"unix://{sock}"


async def _build(uri: str, expr: str) -> tuple[str, str]:
    """The output path, and everything the client read, as Nix's own log messages."""
    rc, out, err, both = await run_subproc(
        [
            *(str(NIX_BIN), "build", "--store", uri, "--max-jobs", "0", "--no-link", "--print-out-paths", "--impure"),
            *("--log-format", "internal-json", "--verbose", "--expr", expr),
        ],
        verbose=False,
    )
    assert rc == 0, both
    return out.strip(), err


def _quiet(name: str) -> str:
    return (
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f"args = [ \"-c\" ''{QUIET}'' ]; }}"
    )


@pytest.fixture
def beats(monkeypatch: pytest.MonkeyPatch) -> list[Connection]:
    """The connection of each beat a client read."""
    monkeypatch.setattr(build_beat, "BEAT_INTERVAL", BEAT)
    heard: list[Connection] = []
    note = Connection.note_beat

    def noted(self: Connection) -> None:
        heard.append(self)
        note(self)

    monkeypatch.setattr(Connection, "note_beat", noted)
    return heard


@pytest.mark.parametrize("older", [None, "builder", "central"])
async def test_a_quiet_build_beats_between_two_pynixds_that_know_it(
    older: str | None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, beats: list[Connection]
) -> None:
    without = wire.PYNIXD_FEATURES - {FEATURE_PYNIXD_BUILD_BEAT}
    if older == "builder":
        monkeypatch.setattr(DaemonProxy, "pynixd_features", without)
    elif older == "central":
        monkeypatch.setattr(wire, "PYNIXD_FEATURES", without)
    async with _central_and_builder(tmp_path) as (_central, served, uri):
        out, read = await _build(uri, _quiet(f"quiet-{older}"))
        assert await served.engine.query_path_info(out) is not None
    if older is None:
        assert len(beats) > 3
        assert len(set(beats)) == 1, "one build has one session"
    else:
        assert beats == []
    assert str(BEAT_ACTIVITY) not in read, "Nix aborts on a result of an activity that it never saw start"


def _first_time(
    monkeypatch: pytest.MonkeyPatch, handler: Callable[[Any, Callable[[], Awaitable[Any]]], Awaitable[Any]]
) -> itertools.count[int]:
    """Answer the first build a pynixd gets from another one with *handler*; the count says how many it got."""
    whole = build_beat.beating
    asked = itertools.count()

    async def beating(client: Any, work: Callable[[], Awaitable[Any]]) -> Any:
        if FEATURE_PYNIXD_BUILD_BEAT in client.standard_features and next(asked) == 0:
            return await handler(client, work)
        return await whole(client, work)

    monkeypatch.setattr(build_derivation, "beating", beating)
    return asked


@CUT_OFF
async def test_a_build_that_the_builder_lost_is_tried_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, beats: list[Connection]
) -> None:
    """nixidae/nixidae#2379: a pynixd that answers every handshake, and never the build."""

    async def one_beat_and_nothing(client: Any, _work: object) -> None:
        async def lost() -> None:
            await anyio.sleep_forever()

        await build_beat.beating(client, lost, 3600)

    asked = _first_time(monkeypatch, one_beat_and_nothing)
    async with _central_and_builder(tmp_path) as (_central, served, uri):
        out, read = await _build(uri, _quiet("lost"))
        assert await served.engine.query_path_info(out) is not None
    assert next(asked) == 2
    assert len(set(beats)) == 2
    assert "gave no sign of life" in read


@CUT_OFF
@pytest.mark.parametrize("shape", [Shape.FIXED, Shape.FLOATING])
async def test_the_outputs_of_a_build_whose_answer_got_lost_come_back(
    shape: Shape, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, beats: list[Connection]
) -> None:
    async def builds_and_says_nothing(client: Any, work: Callable[[], Awaitable[Any]]) -> None:
        await build_beat.beating(client, work)
        await anyio.sleep_forever()

    asked = _first_time(monkeypatch, builds_and_says_nothing)
    async with _central_and_builder(tmp_path) as (_central, served, uri):
        out, read = await _build(uri, expression(shape, f"unsaid-{shape}"))
        info = await served.engine.query_path_info(out)
        text = b"".join([piece async for piece in served.nar_pieces(info.path)]) if info is not None else b""
    assert next(asked) == 1, "it was built once"
    assert beats
    assert said(shape).encode() in text
    assert "never said that the build ended" in read
