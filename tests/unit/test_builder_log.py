"""A build on another store leaves its log in the local store, as Nix's build hook does.

`build-remote.sh:74` of Nix's functional suite reads it back with
`nix log --store $TEST_ROOT/machine0`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from nix_daemon_protocol.logs import ActivityField, LogNext, LogResult
from nix_daemon_protocol.protocol import FieldType, ResultType
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.execution import keeps_build_log, kept_on_the_builder, log_file_line
from pynixd.serde import BuildDerivationResponse, BuildResult, BuildResultStatus
from pynixd.store.base import get_current_system
from tests._conftest.execution import FakeSandbox, Logs, fake_executor, queued, sandbox_settings
from tests._conftest.placement import FakeStore, options

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from nix_daemon_protocol.logs import LogMessage

DRV_NAME = "0000000000000000000000000000000x-x.drv"


def _line(text: str, result_type: int = ResultType.BUILD_LOG_LINE) -> LogResult:
    return LogResult(act_id=1, result_type=result_type, fields=[ActivityField(type=FieldType.STRING, valstr=text)])


async def _build(
    overrides: dict[str, str] | None = None, *, platform: str = "x86_64-linux", keep_failed: bool = False
) -> QueuedBuild:
    sent = options(1)
    sent.overrides = overrides or {}
    sent.keep_failed = keep_failed
    return await queued(
        BuildQueue(), platform=platform, options=None if overrides is None and not keep_failed else sent
    )


def _log_file(*messages: LogNext | LogResult) -> bytes:
    """The text `_OutputClock` collects from a builder's stream, one message at a time."""
    return b"".join(line for message in messages if (line := log_file_line(message)) is not None)


async def test_the_builder_lines_make_the_log() -> None:
    text = _log_file(
        LogNext(text="building '/nix/store/x.drv' on 'ssh-ng://localhost'\n"),
        _line("hi-input1"),
        _line(""),
        _line("post-build", ResultType.POST_BUILD_LOG_LINE),
        _line("buildPhase", ResultType.SET_PHASE),
        _line("done"),
    )
    assert text == b'hi-input1\n\n@nix {"action":"setPhase","phase":"buildPhase"}\ndone\n'


async def test_a_line_that_is_not_utf8_keeps_its_bytes() -> None:
    """`test_build_equivalence.py`'s `binary-log`: a gzip header on stderr failed the build with UnicodeEncodeError.

    A log field reads with `surrogateescape`, so the encode takes the same handler back to the builder's bytes.
    """
    line = b"\x1f\x8b\x08not-utf8".decode("utf-8", errors="surrogateescape")
    assert _log_file(_line(line)) == b"\x1f\x8b\x08not-utf8\n"


async def test_a_silent_build_keeps_an_empty_log() -> None:
    assert keeps_build_log(await _build({}))
    assert _log_file() == b""


async def test_keep_build_log_false_keeps_none() -> None:
    assert not keeps_build_log(await _build({"keep-build-log": "false"}))


async def test_the_log_goes_to_the_local_store_under_the_base_name() -> None:
    """`AddBuildLog` carries the base name (`daemon.cc:1013`); a whole path made Nix refuse it."""
    logs = Logs()
    queue = BuildQueue()
    build = await queued(queue)
    await fake_executor(queue, {}, logs=logs).keep_log(build, _log_file(_line("hi-input1")))
    assert logs.written == [(DRV_NAME, b"hi-input1\n")]


async def test_a_log_the_store_refuses_keeps_the_build() -> None:
    """`LogFile` failing ends Nix's goal; pynixd keeps the build, which has its outputs."""
    queue = BuildQueue()
    build = await queued(queue)
    await fake_executor(queue, {}, logs=Logs(fails=True)).keep_log(build, _log_file(_line("hi-input1")))


async def test_keep_failed_warns_that_the_builder_kept_the_directory() -> None:
    """`build-remote.sh:87`: the hook's warning, with its hint for a build this machine could run."""
    warning = kept_on_the_builder(await _build(platform=get_current_system(), keep_failed=True))
    assert warning is not None
    assert "The failed build directory was kept on the remote builder due to `--keep-failed`." in warning
    assert "--builders ''" in warning


async def test_a_foreign_platform_gets_no_hint() -> None:
    warning = kept_on_the_builder(await _build(platform="riscv64-none", keep_failed=True))
    assert warning is not None
    assert "--builders" not in warning


async def test_a_directory_that_no_builder_keeps_is_not_promised() -> None:
    build = await _build(platform=get_current_system(), keep_failed=True)
    warning = kept_on_the_builder(build, kept=False)
    assert warning is not None
    assert "was kept" not in warning
    assert "ignores `--keep-failed`" in warning


async def test_no_warning_without_keep_failed() -> None:
    assert kept_on_the_builder(await _build(platform=get_current_system())) is None


@dataclass
class _SandboxBuild:
    """What the local side did after pynixd's sandbox built into a store."""

    kept: list[tuple[str, bytes]]
    """The logs the local store kept."""
    told: str
    """The text the executor itself told the build's clients."""
    hooks: int
    """The local post-build hook's runs."""


async def _sandbox_build(
    store_id: StoreId, status: BuildResultStatus = BuildResultStatus.BUILT, *, keep_failed: bool = False
) -> _SandboxBuild:
    async def prints(on_log: Callable[[LogMessage], Awaitable[None]]) -> None:
        await on_log(_line("hi-input1"))

    async def builds() -> BuildDerivationResponse:
        return BuildDerivationResponse(result=BuildResult(status=status))

    sandbox = FakeSandbox(store_id=store_id, build=builds, during=prints)
    stores = {LOCAL_STORE_ID: FakeStore(LOCAL_STORE_ID), store_id: FakeStore(store_id)}
    logs = Logs()
    queue = BuildQueue()
    executor = fake_executor(queue, stores, here=sandbox, sandboxes={store_id: sandbox}, logs=logs)
    sent = options(1)
    sent.keep_failed = keep_failed
    build = await queued(queue, platform=get_current_system(), options=sent)
    told: list[str] = []
    post = build.post_log_and_fanout

    async def tell(message: LogMessage) -> None:
        if isinstance(message, LogNext):
            told.append(message.text)
        await post(message)

    # The queue closes the log when the build completes, so the test reads each message as it is told.
    build.post_log_and_fanout = tell  # type: ignore[assignment]  # a spy on one build
    await executor.build_in_sandbox(build, stores[store_id], sandbox, sandbox_settings())
    return _SandboxBuild(kept=logs.written, told="".join(told), hooks=len(sandbox.hooks))


async def test_a_sandbox_build_into_another_store_leaves_its_log_here() -> None:
    """`ssh-ng://localhost?remote-store=...` is a store pynixd builds into itself; `build-remote.sh:74` reads its log."""
    assert (await _sandbox_build(StoreId("session-1"))).kept == [(DRV_NAME, b"hi-input1\n")]


async def test_the_local_builder_writes_its_own_log() -> None:
    """Into the local store the sandbox writes the log itself, so the executor adds none."""
    assert (await _sandbox_build(LOCAL_STORE_ID)).kept == []


@pytest.mark.parametrize(("store_id", "warned"), [(StoreId("session-1"), True), (LOCAL_STORE_ID, False)])
async def test_keep_failed_into_another_store_warns_as_a_builder_does(store_id: StoreId, warned: bool) -> None:
    """`build-remote.sh:87`: a failed build into another store kept its directory there, not here."""
    done = await _sandbox_build(store_id, BuildResultStatus.PERMANENT_FAILURE, keep_failed=True)
    assert ("kept on the remote builder" in done.told) is warned


@pytest.mark.parametrize(("store_id", "runs"), [(StoreId("session-1"), 1), (LOCAL_STORE_ID, 0)])
async def test_a_build_into_another_store_runs_the_local_post_build_hook(store_id: StoreId, runs: int) -> None:
    """`build-remote-input-addressed.sh:35` counts the hook on the builder and again here (`buildWithHook`).

    Into the local store the sandbox's own build runs the hook, so the executor runs none.
    """
    assert (await _sandbox_build(store_id)).hooks == runs
