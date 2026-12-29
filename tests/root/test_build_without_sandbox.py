"""An unsandboxed build as root runs as the build user itself (`setUser`, `derivation-builder.cc:1037`).

No user namespace maps it, and no PID namespace ends what it leaves behind: `killUser` does
(`killSandbox`, `:156`). The guest's `root` suite runs these as root; anywhere else they skip.
"""

from __future__ import annotations

import contextlib
import grp
import os
import pwd
import signal
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.store_dir import real_store_dir, set_real_store_dir, set_store_dir, store_dir
from pynixd_store.builder import cgroup as build_cgroup, local, users as build_users
from pynixd_store.builder.helpers import Helpers
from tests._conftest.helpers import rmtree_robust
from tests._conftest.metrics import fallthroughs
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.root._own import GROUP, ROOT

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

HERE = ROOT / "without-sandbox"
SLEEP = Path("/run/current-system/sw/bin/sleep")

pytestmark = [
    pytest.mark.skipif(os.geteuid() != 0, reason="build users need root"),
    pytest.mark.skipif(not SLEEP.exists(), reason=f"the builder leaves {SLEEP} behind"),
]

# The builder's real ids and groups, and a process it leaves running.
WHO = f"""while read k v rest; do [ $k = Uid: ] && u=$v; [ $k = Gid: ] && g=$v; [ $k = Groups: ] && s="$v $rest"; done < /proc/self/status
{SLEEP} 600 < /dev/null > /dev/null 2>&1 &
echo $u $g $s > $out"""


@pytest.fixture(autouse=True)
def _keep_store_dirs() -> Iterator[None]:
    """A server sets the process's store directories (`instance.py:113`); the session's server needs its own back."""
    saved, saved_real = store_dir(), real_store_dir()
    yield
    set_store_dir(saved)
    set_real_store_dir(saved_real)


@pytest.fixture(autouse=True)
def _clean() -> None:
    rmtree_robust(HERE)


def _build_uids() -> set[int]:
    return {pwd.getpwnam(member).pw_uid for member in grp.getgrnam(GROUP).gr_mem}


def _processes_of(uid: int) -> list[int]:
    found = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            with contextlib.suppress(OSError):
                if entry.stat().st_uid == uid:
                    found.append(int(entry.name))
    return found


@contextlib.asynccontextmanager
async def _serve(tmp_path: Path, side: Side) -> AsyncIterator[tuple[list[str], dict[str, str], Path]]:
    base = HERE / side.name
    store, state, logs = base / "store", base / "var/nix", base / "var/log/nix"
    socket = tmp_path / f"{side.name}.sock"
    nix_config = for_test_store(substituters=())
    nix_config.build_users_group = GROUP
    nix_config.sandbox = "false"
    spec = make_test_spec(
        store_id="local",
        store_path=base,
        no_probe=True,
        nix_config=nix_config,
        store_dir=store,
        state_dir=state,
        log_dir=logs,
    )
    env = {"NIX_STORE_DIR": str(store), "NIX_STATE_DIR": str(base / "client"), "NIX_LOG_DIR": str(logs)}
    async with serve(side, spec, socket):
        yield [str(NIX_BIN), "build", "--store", f"unix://{socket}", "--impure"], env, store


async def _build_who(tmp_path: Path, side: Side) -> tuple[list[int], Path]:
    expr = (
        f'derivation {{ name = "who-{side.name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f"args = [ (builtins.toFile \"who.sh\" ''\n{WHO}\n'') ]; }}"
    )
    async with _serve(tmp_path, side) as (build, env, store):
        # No substituter: the host daemon that the suite's default names keeps `/nix/store`, and a
        # query for a path of this relocated store fails there. Nix throws that failure without
        # `--fallback` (`substitution-goal.cc:147`). nixidae/nixidae#1261.
        _rc, out, _err, _both = await run_subproc(
            [*build, "--no-link", "--print-out-paths", "--expr", expr], env=dict(env), nix_config={"substituters": ""}
        )
    real = store / out.strip().rsplit("/", 1)[-1]
    return [int(word) for word in real.read_text().split()], real


@pytest.mark.parametrize("cgroup", [True, False], ids=["cgroup", "no-cgroup"])
async def test_an_unsandboxed_build_runs_as_the_build_user_and_leaves_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cgroup: bool
) -> None:
    """A build cgroup kills what is left on its own; without one, as for Nix, `killUser` must."""
    if not cgroup:

        @contextlib.asynccontextmanager
        async def no_cgroup(_most_bytes: int | None = None) -> AsyncIterator[None]:
            yield None

        monkeypatch.setattr(build_cgroup, "build_cgroup", no_cgroup)
    before = fallthroughs("BuildDerivation")
    ids, output = await _build_who(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "the daemon built the pynixd side's build"
    uid, gid, *groups = ids

    assert uid in _build_uids(), f"uid {uid} built, not a build user"
    assert gid == grp.getgrnam(GROUP).gr_gid
    assert gid not in groups, "the primary group is not a supplementary one (`SimpleUserLock`, `user-lock.cc:126`)"
    assert output.stat().st_uid == 0, "a registered output belongs to root"
    assert _processes_of(uid) == [], "killUser leaves no process of the build user"


async def test_an_unsandboxed_build_user_build_writes_what_the_daemons_writes(tmp_path: Path) -> None:
    here, here_out = await _build_who(tmp_path, Side.pynixd)
    there, there_out = await _build_who(tmp_path, Side.daemon)

    # Each takes a free build user, not always the same one.
    assert here[1:] == there[1:]
    assert here[0] in _build_uids()
    assert there[0] in _build_uids()
    assert here_out.stat().st_uid == there_out.stat().st_uid == 0
    assert _processes_of(here[0]) == _processes_of(there[0]) == []


@contextlib.asynccontextmanager
async def _no_cgroup(_most_bytes: int | None = None) -> AsyncIterator[None]:
    yield None


def _alive(uid: int) -> list[int]:
    """The processes of *uid*, without those that only wait for their parent to reap them."""
    found = []
    for pid in _processes_of(uid):
        with contextlib.suppress(OSError):
            if Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[0] not in "ZX":
                found.append(pid)
    return found


STOPPED = {
    "timeout": (("--timeout", "3"), f"exec {SLEEP} 600"),
    "silent": (("--max-silent-time", "3"), f"exec {SLEEP} 600"),
    "log-limit": (("--max-build-log-size", "4000"), "while :; do echo more; done"),
}


@pytest.mark.parametrize("stop", list(STOPPED))
@pytest.mark.parametrize("side", list(Side))
async def test_a_stopped_build_leaves_no_process_of_the_build_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, side: Side, stop: str
) -> None:
    """The next build of that user would share its processes with this one, one in a session of its own included.

    Nix ends them each time a build ends (`killChild`, `unix-derivation-builder.cc:115`). nixidae/security#88.
    """
    monkeypatch.setattr(build_cgroup, "build_cgroup", _no_cgroup)
    options, then = STOPPED[stop]
    # A file, not a line of the log: Nix drops the whole read that passes the log limit
    # (`derivation-building-goal.cc:1063`), and on a busy host that read holds all the builder wrote.
    shared = HERE / "shared"
    shared.mkdir(parents=True)
    shared.chmod(0o777)
    witness = shared / "left-two-behind"
    script = f"""{SLEEP.with_name("setsid")} {SLEEP} 600 < /dev/null > /dev/null 2>&1 &
{SLEEP} 600 < /dev/null > /dev/null 2>&1 &
{SLEEP} 0.5
: > {witness}
{then}"""
    expr = (
        f'derivation {{ name = "stopped-{side.name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f"args = [ (builtins.toFile \"stopped.sh\" ''\n{script}\n'') ]; }}"
    )
    async with _serve(tmp_path, side) as (build, env, _store):
        rc, _out, err, _both = await run_subproc(
            [*build, "--no-link", "--print-build-logs", *options, "--expr", expr],
            env=dict(env),
            nix_config={"substituters": ""},
            expected_retcode=None,
        )
        left = {uid: _alive(uid) for uid in _build_uids()}
    assert rc != 0, err
    assert witness.exists(), "the builder left nothing, so this test proves nothing"
    assert {uid: pids for uid, pids in left.items() if pids} == {}


async def test_a_build_user_has_no_process_when_it_gets_its_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Root writes in that directory next, so nothing may run that could put a link there first. pynixd does not end what
    runs, which may be another pool's build: it takes the one user with no process.

    `prepareUser` (`unix-derivation-builder.cc:259`): "must be done before any chownToBuilder() calls".
    nixidae/security#89.
    """
    *taken, free = sorted(_build_uids())
    old = {uid: subprocess.Popen([SLEEP, "600"], user=uid) for uid in taken}
    given: list[tuple[int, bool]] = []
    chown_to = build_users.chown_to

    def watched(user: build_users.BuildUser | None, path: Path) -> None:
        if user is not None:
            given.append((user.uid, user.uid in old and old[user.uid].poll() is None))
        chown_to(user, path)

    monkeypatch.setattr(build_users, "chown_to", watched)
    try:
        await _build_who(tmp_path, Side.pynixd)
        assert [uid for uid, process in old.items() if process.poll() is not None] == [], (
            "another program's process ended"
        )
    finally:
        for process in old.values():
            process.kill()
            process.wait()
    assert given, "nothing was given to a build user, so this test proves nothing"
    assert [uid for uid, alive in given if alive] == []
    assert {uid for uid, _alive in given} == {free}


async def test_a_build_fails_when_each_user_has_processes_of_others(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No lock ends that wait, and nobody else may either, so it has a limit. nixidae/nixidae#2387."""
    monkeypatch.setattr(local, "BUSY_SECONDS", 1.0)
    old = [subprocess.Popen([SLEEP, "600"], user=uid) for uid in _build_uids()]
    expr = 'derivation { name = "no-user"; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" ": > $out" ]; }'
    try:
        async with _serve(tmp_path, Side.pynixd) as (build, env, _store):
            rc, _out, err, _both = await run_subproc(
                [*build, "--no-link", "--expr", expr],
                env=dict(env),
                nix_config={"substituters": ""},
                expected_retcode=None,
            )
        assert rc != 0
        assert "every free build user has processes of another program" in err, err
        assert [process.poll() for process in old] == [None] * len(old), "another program's process ended"
    finally:
        for process in old:
            process.kill()
            process.wait()


@pytest.mark.parametrize("zygote", [True, False], ids=["zygote", "own-process"])
async def test_ending_a_users_processes_ends_that_users_alone(zygote: bool) -> None:
    """With the store's zygote, and in a process of its own where there is none."""
    first, second, *_ = sorted(_build_uids())
    old = [subprocess.Popen([SLEEP, "600"], user=uid) for uid in (first, second)]
    try:
        async with contextlib.AsyncExitStack() as stack:
            helpers = await stack.enter_async_context(Helpers()) if zygote else None
            await local._end_processes(build_users.BuildUser(first, 0, -1), helpers)
        assert [process.poll() for process in old] == [-signal.SIGKILL, None]
    finally:
        for process in old:
            process.kill()
            process.wait()
