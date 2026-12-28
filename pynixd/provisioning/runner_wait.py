"""The controller's end of a runner build (:mod:`pynixd_store.builder.runner`, nixidae/nixidae#1560, spike).

:func:`build` starts this as the helper's process, on the build's terminal: ``python -I -m
pynixd.provisioning.runner_wait TOP SPEC CONTAINER READY``. It checks that the runner's spec holds the job's
builder, arguments and environment, touches READY so the runner starts, copies the runner's log to the terminal
through the API, and writes the builder's exit status to TOP once the runner ended. A set-up error goes to TOP
as well, as the other sites' do.

With a fifth argument, LAUNCH, the runner runs ``/bin/launcher`` (pynixd/launcher) on nixkube's NRI store route:
the log comes through a FIFO in LAUNCH and the status through a file there, and this reads nothing through the
API (:func:`wait_launched`, ``pynixd/docs/design/build-pod-isolation.md``).

Killing this process does not stop the runner: central deletes the pod once the controller reports.
"""

from __future__ import annotations

import contextlib
import json
import os
import stat
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import anyio
import kr8s.asyncio
from kr8s.asyncio.objects import Pod

from pynixd_store.builder.runner import (
    ETC_NAME,
    EXIT_NAME,
    LAUNCH_EXIT,
    LAUNCH_LOG,
    LAUNCH_READY,
    POD_NAME_VARIABLE,
    POD_NAMESPACE_VARIABLE,
    STATUS_NAME,
    RunnerState,
    etc_files,
    exit_status,
    from_container,
    invocation,
    mismatch,
    runner_state,
)

if TYPE_CHECKING:
    from collections.abc import Callable

POD_HOSTS: Final = "/etc/hosts"
"""The controller's ``/etc/hosts``, which the kubelet writes for the pod."""
STATUS_BYTES: Final = 4
"""The launcher's exit file: a number up to 255 and a newline."""


class SetupError(Exception):
    """The runner cannot run this build."""


async def _until(pod: Pod, container: str, done: Callable[[RunnerState], bool]) -> RunnerState:
    """The runner's state once *done* holds for it, from a read and a watch from that read's version."""
    await pod.refresh()
    state = runner_state(pod.raw, container)
    while not done(state):
        if state.refused is not None:
            raise SetupError(f"the runner container does not start: {state.refused}")
        async with contextlib.aclosing(pod.watch()) as events:
            async for _event, changed in events:
                state = runner_state(changed.raw, container)
                if done(state) or state.refused is not None:
                    break
            else:
                # The API server closed the watch: read again.
                await pod.refresh()
                state = runner_state(pod.raw, container)
    return state


async def _follow(pod: Pod, container: str) -> None:
    """Copy the runner's log, as the runtime wrote it, to stdout: the build's terminal."""
    params = {"follow": "true", "container": container}
    async with (
        pod.api.call_api(
            "GET",
            version="v1",
            url=f"pods/{pod.name}/log",
            namespace=pod.namespace,
            params=params,
            stream=True,
            timeout=None,
        ) as response,
        contextlib.aclosing(response.aiter_bytes()) as pieces,
    ):
        async for piece in pieces:
            await anyio.to_thread.run_sync(os.write, 1, piece)


async def _write_etc(top: Path, spec: dict[str, Any]) -> None:  # Any: the job's ChildSpec JSON
    files = etc_files(
        uid=spec["sandbox_uid"],
        gid=spec["sandbox_gid"],
        network=not spec["private_network"],
        pod_hosts=await anyio.Path(POD_HOSTS).read_text(),
    )
    etc = anyio.Path(top / ETC_NAME)
    await etc.mkdir()
    for name, text in files.items():
        await (etc / name).write_text(text)
        await (etc / name).chmod(0o644)


async def copy_log(log: int, out: int) -> None:
    """Copy the FIFO *log* to *out* until every writer closed it.

    Opened non-blocking before any writer: Linux reports a hang-up on a FIFO only once a writer has come
    (``pipe_poll``), so this waits for the launcher instead of reading an end at once."""
    while True:
        await anyio.wait_readable(log)
        try:
            piece = os.read(log, 1 << 16)
        except BlockingIOError:
            continue
        if not piece:
            return
        await anyio.to_thread.run_sync(os.write, out, piece)


def read_status(path: Path) -> int:
    """The builder's exit status in *path*, a file of a directory the builder can write.

    So no link is followed, a FIFO does not block, and only a short number is taken: an error never repeats the content.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        raise SetupError("the runner's launcher ended without the builder's exit status") from None
    except OSError as error:
        raise SetupError(f"the runner's exit status cannot be opened: {error.strerror}") from None
    try:
        text = os.read(fd, STATUS_BYTES + 1) if stat.S_ISREG(os.fstat(fd).st_mode) else b""
    finally:
        os.close(fd)
    if len(text) > STATUS_BYTES or not text.strip().isdigit() or int(text) > 255:
        raise SetupError("the runner's exit status is not a file with a number from 0 to 255")
    return int(text)


async def wait_launched(top: Path, spec_file: Path, ready: Path, launch: Path, out: int = 1) -> None:
    """The NRI store route: the runner's ``/bin/launcher`` runs the builder, and the log and exit status come
    through *launch*. No API: central wrote the runner's command from the same job this spec is."""
    spec: dict[str, Any] = json.loads(await anyio.Path(spec_file).read_text())  # Any: the job's ChildSpec JSON
    await _write_etc(top, spec)
    # Before `ready`: the kubelet mounts it in the runner by subPath when it creates the runner.
    await anyio.Path(launch).mkdir(parents=True, exist_ok=True)
    log_path = launch / LAUNCH_LOG
    await anyio.to_thread.run_sync(os.mkfifo, log_path, 0o600)
    log = os.open(log_path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    try:
        # The launcher's open for writing returns once a reader is there, so the reader comes first. `ready`
        # also ends the controller's postStart hook, which runs beside this process, not before it.
        await anyio.Path(launch / LAUNCH_READY).touch()
        await anyio.Path(ready).touch()
        await copy_log(log, out)
    finally:
        os.close(log)
    # The launcher writes its status before it closes the log: an end without one is a launcher that died.
    status = await anyio.to_thread.run_sync(read_status, launch / LAUNCH_EXIT)
    await anyio.Path(top / EXIT_NAME).write_text(str(status))


async def wait(top: Path, spec_file: Path, container: str, ready: Path) -> None:
    spec: dict[str, Any] = json.loads(await anyio.Path(spec_file).read_text())  # Any: the job's ChildSpec JSON
    expected = invocation(spec["builder"], spec["args"], spec["env"])
    api = await kr8s.asyncio.api()
    pod = await Pod.get(os.environ[POD_NAME_VARIABLE], namespace=os.environ[POD_NAMESPACE_VARIABLE], api=api)
    runner = next((c for c in pod.raw["spec"]["containers"] if c["name"] == container), None)
    if runner is None:
        raise SetupError(f"the pod has no container named {container!r}")
    if (differs := mismatch(expected, from_container(runner))) is not None:
        raise SetupError(f"the runner container does not run this build: {differs}")
    await _write_etc(top, spec)
    # The kubelet mounts each of them in the runner when it creates it, after the controller's postStart hook.
    await anyio.Path(ready).touch()
    await _until(pod, container, lambda state: state.started)
    await _follow(pod, container)
    ended = await _until(pod, container, lambda state: state.terminated is not None)
    if ended.terminated is None:
        raise SetupError("the runner container's state has no end")
    await anyio.Path(top / EXIT_NAME).write_text(str(exit_status(ended.terminated)))


def main() -> None:
    top, spec_file, container, ready, *launch = sys.argv[1:]
    try:
        if launch:
            anyio.run(wait_launched, Path(top), Path(spec_file), Path(ready), Path(launch[0]), 1)
        else:
            anyio.run(wait, Path(top), Path(spec_file), container, Path(ready))
    except SetupError as error:
        (Path(top) / STATUS_NAME).write_text(str(error))
        sys.exit(1)


if __name__ == "__main__":
    main()
