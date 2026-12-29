"""The zygote forks a build's sandbox helper, and the helper dies with whoever owns it (nixidae/nixidae#1590)."""

from __future__ import annotations

import contextlib
import json
import os
import platform
import resource
import signal
import subprocess
import sys
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import pytest

from pynixd_store.builder.helpers import Helpers
from tests.unit.test_build_child import _spec

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd_store.builder.helpers import ForkedHelper

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="the zygote forks Linux helpers")

OWNER = """
import os, sys, anyio, structlog
from pathlib import Path
from pynixd_store.builder.helpers import Helpers

# Its default is stdout, which carries the pids.
structlog.configure(logger_factory=structlog.PrintLoggerFactory(file=sys.stderr))

async def main():
    async with Helpers() as helpers:
        null = os.open(os.devnull, os.O_RDWR)
        _read, write = os.pipe()
        helper = await helpers.start(Path(sys.argv[1]), null, write, None)
        print(helper.pid, helpers.zygote_pid, flush=True)
        await anyio.sleep_forever()

anyio.run(main)
"""


class Started:
    """A helper with the parent's ends of its terminal and its status pipe."""

    def __init__(self, process: ForkedHelper, log_fd: int, status_fd: int) -> None:
        self.process = process
        self._log_fd = log_fd
        self._status_fd = status_fd

    async def log(self) -> str:
        """Everything the builder wrote, once every copy of its terminal is closed."""
        return await anyio.to_thread.run_sync(_read_all, self._log_fd, abandon_on_cancel=True)

    async def setup_error(self) -> str:
        return await anyio.to_thread.run_sync(_read_all, self._status_fd, abandon_on_cancel=True)


def _read_all(fd: int) -> str:
    with os.fdopen(os.dup(fd), "rb") as stream:
        return stream.read().decode()


@contextlib.asynccontextmanager
async def _started(
    helpers: Helpers, tmp_path: Path, script: str, name: str = "one", **over: object
) -> AsyncIterator[Started]:
    directory = tmp_path / name
    directory.mkdir()
    spec_file = directory / "spec.json"
    spec_file.write_text(json.dumps(_spec(directory / "root", script, **over)))
    log_read, log_write = os.pipe()
    status_read, status_write = os.pipe()
    process = await helpers.start(spec_file, log_write, status_write, None)
    os.close(log_write)
    os.close(status_write)
    try:
        yield Started(process, log_read, status_read)
    finally:
        with anyio.CancelScope(shield=True):
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            with anyio.fail_after(10):
                await process.wait()
            os.close(log_read)
            os.close(status_read)


async def test_a_builder_writes_its_log_and_gives_its_exit_code(tmp_path: Path) -> None:
    async with Helpers() as helpers, _started(helpers, tmp_path, "echo hello; exit 3") as helper:
        assert await helper.log() == "hello\n"
        assert await helper.process.wait() == 3
        assert await helper.setup_error() == ""


async def test_a_setup_error_reaches_the_status_pipe(tmp_path: Path) -> None:
    async with Helpers() as helpers:
        spec_file = tmp_path / "spec.json"
        spec = _spec(tmp_path / "root", "true", binds=[("/missing", "/no/such/source", False)])
        spec_file.write_text(json.dumps(spec))
        null = os.open(os.devnull, os.O_RDWR)
        read, write = os.pipe()
        process = await helpers.start(spec_file, null, write, None)
        os.close(write)
        os.close(null)
        assert "/no/such/source" in await anyio.to_thread.run_sync(_read_all, read)
        assert await process.wait() == 1
        os.close(read)


async def test_builds_share_one_zygote_and_run_at_once(tmp_path: Path) -> None:
    async with Helpers() as helpers, _started(helpers, tmp_path, "read _; exit 0", "a") as first:
        zygote = helpers.zygote_pid
        async with _started(helpers, tmp_path, "exit 5", "b") as second:
            # The second ends while the first runs, so neither holds the other's log.
            assert await second.log() == ""
            assert await second.process.wait() == 5
            assert helpers.zygote_pid == zygote
        await first.process.wait()


async def test_a_removal_deletes_trees_the_builder_made_read_only(tmp_path: Path) -> None:
    trees = [tmp_path / "chroot", tmp_path / "top"]
    for tree in trees:
        (tree / "a/b").mkdir(parents=True)
        (tree / "a/b/file").write_text("x")
        (tree / "a/link").symlink_to(tmp_path)
        (tree / "a/b").chmod(0o500)
    async with Helpers() as helpers:
        assert await helpers.remove([*trees, tmp_path / "absent"])
    assert list(tmp_path.iterdir()) == []


@pytest.mark.skipif(os.geteuid() == 0, reason="root deletes it")
async def test_a_removal_that_fails_is_left_to_the_caller(tmp_path: Path) -> None:
    tree = tmp_path / "locked/tree"
    tree.mkdir(parents=True)
    tree.parent.chmod(0o500)
    try:
        async with Helpers() as helpers:
            assert not await helpers.remove([tree])
    finally:
        tree.parent.chmod(0o700)
    assert tree.exists()


async def test_a_killed_helper_ends_its_builder(tmp_path: Path) -> None:
    async with Helpers() as helpers, _started(helpers, tmp_path, "while :; do :; done") as helper:
        helper.process.kill()
        assert await helper.process.wait() == -signal.SIGKILL
        with anyio.fail_after(10):
            assert await helper.log() == ""


async def test_a_dead_zygote_takes_its_builds_and_the_next_build_gets_another(tmp_path: Path) -> None:
    async with Helpers() as helpers:
        async with _started(helpers, tmp_path, "while :; do :; done", "a") as first:
            zygote = helpers.zygote_pid
            assert zygote is not None
            os.kill(zygote, signal.SIGKILL)
            with anyio.fail_after(10):
                assert await first.process.wait() == -signal.SIGKILL
                assert await first.log() == ""
        async with _started(helpers, tmp_path, "exit 4", "b") as second:
            assert await second.process.wait() == 4
            assert helpers.zygote_pid != zygote


async def test_a_builder_inherits_no_descriptor_and_no_ignored_signal(tmp_path: Path) -> None:
    script = "echo /proc/self/fd/*; while read -r k v; do case $k in SigIgn:) echo $v;; esac; done < /proc/self/status"
    async with (
        Helpers() as helpers,
        _started(helpers, tmp_path, "while :; do :; done", "a"),
        _started(helpers, tmp_path, script, "b") as helper,
    ):
        fds, ignored = (await helper.log()).splitlines()
    assert {name.rpartition("/")[2] for name in fds.split()} <= {"0", "1", "2", "3"}
    ours = (signal.SIGINT, signal.SIGPIPE, signal.SIGXFSZ)
    assert [name for name in ours if int(ignored, 16) & (1 << (name - 1))] == []


async def test_a_builder_may_open_as_many_files_as_the_hard_limit_allows(tmp_path: Path) -> None:
    """`bumpFileLimit` (`libmain/shared.cc:130`), whatever limit the process that starts the zygote has."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(1024, hard), hard))
    try:
        async with Helpers() as helpers, _started(helpers, tmp_path, "ulimit -Sn; ulimit -Hn") as helper:
            now, most = (await helper.log()).split()
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
    assert now == most


async def test_a_builder_has_the_stack_limit_that_pynixd_started_with(tmp_path: Path) -> None:
    """An evaluator in pynixd raises the limit before the zygote starts, as `ensureStackSizeAtLeast` does."""
    soft, hard = resource.getrlimit(resource.RLIMIT_STACK)
    resource.setrlimit(resource.RLIMIT_STACK, (60 << 20, hard))
    try:
        async with Helpers() as helpers, _started(helpers, tmp_path, "ulimit -Ss; ulimit -Hs") as helper:
            now, most = (await helper.log()).split()
    finally:
        resource.setrlimit(resource.RLIMIT_STACK, (soft, hard))
    assert now == "8192"
    assert most == ("unlimited" if hard == resource.RLIM_INFINITY else str(hard >> 10))


@pytest.mark.parametrize(
    ("system", "personality"),
    [("x86_64-linux", "00040000"), ("i686-linux", "00040008"), ("armv7l-linux", "00040008")],
)
async def test_a_builder_has_the_personality_that_nix_gives_it(tmp_path: Path, system: str, personality: str) -> None:
    """`setPersonality` (`linux/personality.cc:13`)."""
    if system == "i686-linux" and platform.machine() != "x86_64":
        pytest.skip("Nix changes it on x86_64 alone")
    async with Helpers() as helpers:
        script = "read -r p < /proc/self/personality; echo $p"
        async with _started(helpers, tmp_path, script, system=system) as helper:
            assert (await helper.log()).strip() == personality


async def test_a_killed_pynixd_leaves_no_helper(tmp_path: Path) -> None:
    spec_file = tmp_path / "spec.json"
    spec_file.write_text(json.dumps(_spec(tmp_path / "root", "while :; do :; done")))
    async with await anyio.open_process(
        [sys.executable, "-c", OWNER, str(spec_file)], stdout=subprocess.PIPE, stderr=None
    ) as owner:
        if owner.stdout is None:
            raise RuntimeError("no pipe")
        pids = [int(word) for word in (await owner.stdout.receive()).split()]
        pidfds = [os.pidfd_open(pid) for pid in pids]
        owner.kill()
        with anyio.fail_after(10):
            for pidfd in pidfds:
                await anyio.wait_readable(pidfd)
                os.close(pidfd)
