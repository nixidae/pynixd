"""A build placed on a build pod builder runs in a pod of its own, and a pod's own faults count no store failure.

`Executor.run` sends the build to the pod path; each test reads only what
`run` leaves on the build, the queue and the copies (`store/build_pods.py`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.logs import ActivityField, LogResult, LogStartActivity
from nix_daemon_protocol.protocol import ActivityType, FieldType, ResultType, Verbosity
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.serde import BuildResultStatus, StorePath
from pynixd.store.build_pod_parts import NoNodeNow, PodDisrupted, PodOutOfMemory, PodUnplaced
from tests._conftest.execution import FakeLocal, FakePods, Logs, Streamed, answering, fake_executor, queued
from tests._conftest.placement import FakeStore
from tests.unit.test_untrusted_repair import _info as _repair_info

if TYPE_CHECKING:
    from collections.abc import Iterable

    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd.connection import ClientConn

OUTPUT = "/nix/store/00000000000000000000000000000001-out"
OTHER = "/nix/store/00000000000000000000000000000002-other"


def _info(path: str) -> ValidPathInfo:
    """*path*'s info, input-addressed."""
    return _repair_info().model_copy(update={"path": StorePath(path)})


PODS = StoreId("pods")


class _Holding(FakeLocal):
    """The local store, which holds every path a pod added."""

    async def query_valid_paths(
        self, paths: Iterable[StorePath], *, substitute: bool = False, logs: ClientConn | None = None
    ) -> set[StorePath]:
        del substitute, logs
        return set(paths)


async def _run(pods: FakePods, stream: Streamed | None = None, logs: Logs | None = None) -> QueuedBuild:
    queue = BuildQueue()
    build = await queued(queue, outputs={"out": OUTPUT})
    store = FakeStore(PODS)
    executor = fake_executor(queue, {PODS: store}, local=_Holding(), stream=stream, pods={PODS: pods}, logs=logs)
    await executor.run(build, store)
    return build


@pytest.mark.anyio
async def test_a_pod_no_node_took_marks_the_build_and_counts_a_failure() -> None:
    """The next pod of the build asks for less (`size_pod`'s *unplaced*)."""
    build = await _run(FakePods(PODS, raises=PodUnplaced("build pod x: Unschedulable")))

    assert build.pod_unplaced
    assert build.store_failures == {PODS: 1}
    assert not build.answer.done()


@pytest.mark.anyio
async def test_the_pod_gets_the_staging_of_its_build() -> None:
    """The pod's farm needs the deferred inputs (`PodBuilder.pod_for`)."""
    pods = FakePods(PODS)
    await _run(pods)

    [staged] = pods.staged
    assert staged is not None


@pytest.mark.anyio
async def test_a_disrupted_pod_queues_the_build_again_with_no_failure() -> None:
    build = await _run(FakePods(PODS, raises=PodDisrupted("build pod x: preempted")))

    assert build.retries == 1
    assert build.store_failures == {}
    assert not build.pod_unplaced
    assert not build.answer.done()


@pytest.mark.anyio
async def test_a_node_that_went_before_the_pod_queues_the_build_again_with_no_failure() -> None:
    """nixidae/nixidae#2202: three of these took the build pods away from the build for good."""
    build = await _run(FakePods(PODS, raises=NoNodeNow("pods: each node that fits is cordoned")))

    assert (build.retries, build.store_failures) == (1, {})
    assert not build.answer.done()


@pytest.mark.anyio
async def test_a_build_that_its_pod_did_not_hold_gets_a_larger_one() -> None:
    build = await _run(FakePods(PODS, raises=PodOutOfMemory("x", 1 << 30, 16 << 30)))

    assert build.killed_at_bytes == 1 << 30
    assert (build.retries, build.store_failures) == (1, {})
    assert not build.answer.done()


@pytest.mark.anyio
async def test_a_build_that_the_largest_pod_did_not_hold_fails() -> None:
    build = await _run(FakePods(PODS, raises=PodOutOfMemory("x", 16 << 30, 16 << 30)))

    assert "out of memory at its limit of 16384 MiB, the largest pod" in str(build.answer.result().result.error_msg)


@pytest.mark.anyio
async def test_a_pod_that_realises_another_path_fails_and_nothing_is_pulled() -> None:
    """`checked_result` reads the pod's answer before anything is held or pulled."""
    stream = Streamed()

    build = await _run(FakePods(PODS, answering(BuildResultStatus.BUILT, realised=OTHER)), stream)

    result = build.answer.result().result
    assert result.status == BuildResultStatus.MISC_FAILURE
    assert f"realised out as {OTHER}, not {OUTPUT}" in str(result.error_msg)
    assert stream.calls == []


@pytest.mark.anyio
async def test_the_pull_from_a_pod_takes_its_outputs_alone() -> None:
    """The pull takes what the pod's grant lets it add: its outputs, and a path its content address names."""
    stream = Streamed()

    build = await _run(FakePods(PODS), stream)

    assert build.answer.result().result.status == BuildResultStatus.BUILT
    (call,) = stream.calls
    assert call.admit is not None
    assert call.admit(_info(OUTPUT))
    assert not call.admit(_info(OTHER))


@pytest.mark.anyio
async def test_a_failed_build_in_a_pod_leaves_the_lines_it_printed_here() -> None:
    """The local store keeps the log a client saw, as for any builder (nixidae/nixidae#1760)."""

    async def prints(sink: LogSink) -> None:
        await sink.send(LogStartActivity(act_id=1, level=Verbosity.INFO, type=ActivityType.BUILD, text="building"))
        for text in ("line-one", "line-two"):
            await sink.send(
                LogResult(
                    act_id=1,
                    result_type=ResultType.BUILD_LOG_LINE,
                    fields=[ActivityField(type=FieldType.STRING, valstr=text)],
                )
            )

    logs = Logs()

    build = await _run(FakePods(PODS, answering(BuildResultStatus.PERMANENT_FAILURE), during=prints), logs=logs)

    assert build.answer.result().result.status == BuildResultStatus.PERMANENT_FAILURE
    assert [text for _, text in logs.written] == [b"line-one\nline-two\n"]
