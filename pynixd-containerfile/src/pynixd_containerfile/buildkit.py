"""BuildKit: the builder starts `buildkitd` on the workspace's cache, runs `buildctl` against it, and stops it.

The daemon lives as long as the build. Its state directory is the slot's cache, and a slot builds one derivation
at a time (`pynixd_store.builder.containerfile`), so no two daemons share it. `native` is the snapshotter that
needs nothing more of the sandbox; runc runs each `RUN` step.

A store image a `FROM` line names (`bases`) is a named context: `--oci-layout` gives buildctl the layout, and
`context:<name>=oci-layout://<store>@<digest>` points the `FROM` at it. BuildKit refuses a tag there.

A `buildkitd` the host runs does not meet this one. Each daemon locks only its own `--root`, and listens only on
its own `--addr`. The sandbox has its own `/run`, `/var`, `/etc` and cgroup namespace, so the default paths
and runc's cgroups are the build's own. The network is the host's, so `daemon_args` sets every default that
could change the host's: no CNI or bridge network (`auto` makes one when `/etc/buildkit/cni.json` exists or
`BUILDKIT_NETWORK_BRIDGE_AUTO` is set), no containerd worker, no configuration file but an empty one.

Before the daemon stops, the builder prunes the cache, least recently used first (`prune_args`). The daemon's
own GC is off: it runs a minute apart at most (`control/control.go`), so a daemon that lives for one build
cannot rely on it.
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from .engine import EngineError, executable, run, say
from .layout import manifest_digest, read_index

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping
    from pathlib import Path

    from anyio.abc import Process

    from .engine import Workspace
    from .request import Request

START_SECONDS: Final = 60.0
"""How long `buildkitd` may take to open its socket. It took 0.3 s in the spike of nixidae/nixidae#1944."""
STOP_SECONDS: Final = 30.0
PRUNE_SECONDS: Final = 300.0
SOCKET_POLL_SECONDS: Final = 0.05
DEFAULT_MAX_PERCENT: Final = 80
DEFAULT_MAX_BYTES: Final = 100 * 10**9
"""BuildKit's own cap when nothing sets one: 80 % of the disk, at most 100 GB (`DetectDefaultGCCap`,
`cmd/buildkitd/config/gcpolicy_unix.go`)."""


def socket_path(workspace: Workspace) -> Path:
    return workspace.root / "buildkitd.sock"


def config_path(workspace: Workspace) -> Path:
    return workspace.root / "buildkitd.toml"


def daemon_args(request: Request, workspace: Workspace) -> list[str]:
    return [
        str(executable(request, "buildkitd")),
        "--config",
        str(config_path(workspace)),
        "--root",
        str(workspace.cache),
        "--addr",
        f"unix://{socket_path(workspace)}",
        "--containerd-worker",
        "false",
        "--oci-worker-net",
        "host",
        "--oci-worker-gc=false",
        "--oci-worker-snapshotter",
        "native",
        "--oci-worker-binary",
        str(executable(request, "runc")),
    ]


def default_max_bytes(cache: Path) -> int:
    """BuildKit's own cap for a cache on the disk of *cache*."""
    vfs = os.statvfs(cache)
    return min(vfs.f_blocks * vfs.f_frsize * DEFAULT_MAX_PERCENT // 100, DEFAULT_MAX_BYTES)


def prune_args(request: Request, workspace: Workspace, max_bytes: int) -> list[str]:
    """`buildctl prune` down to *max_bytes*, least recently used first, internal records included."""
    return [
        str(executable(request, "buildctl")),
        "--addr",
        f"unix://{socket_path(workspace)}",
        "prune",
        "--all",
        # Megabytes, which buildctl multiplies by 1e6 again.
        "--keep-storage",
        f"{max_bytes / 1e6:.6f}",
    ]


def store_id(index: int) -> str:
    """The `--oci-layout` name of the *index*-th base: a `FROM` name such as `alpine:3` is no valid one."""
    return f"base{index}"


def build_args(request: Request, workspace: Workspace, digests: Mapping[str, str]) -> list[str]:
    """`buildctl build` for *request*; *digests* holds the manifest digest of each base's layout."""
    args = [
        str(executable(request, "buildctl")),
        "--addr",
        f"unix://{socket_path(workspace)}",
        "build",
        "--progress",
        "plain",
        "--frontend",
        "dockerfile.v0",
        "--local",
        f"context={request.context}",
        "--local",
        f"dockerfile={workspace.containerfile.parent}",
        "--opt",
        f"filename={workspace.containerfile.name}",
        "--opt",
        f"platform={request.platform}",
    ]
    for name, value in sorted(request.build_args.items()):
        args += ["--opt", f"build-arg:{name}={value}"]
    if request.target is not None:
        args += ["--opt", f"target={request.target}"]
    if request.no_cache:
        args.append("--no-cache")
    for index, (name, layout) in enumerate(sorted(request.bases.items())):
        store = store_id(index)
        args += ["--oci-layout", f"{store}={layout}", "--opt", f"context:{name}=oci-layout://{store}@{digests[name]}"]
    return [*args, "--output", f"type=oci,tar=false,dest={request.out}"]


async def _wait_for_socket(path: Path, daemon: Process) -> None:
    """Until *path* exists. `buildkitd` announces nothing else, so its socket is polled, bounded by the caller."""
    while not await anyio.Path(path).exists():
        if daemon.returncode is not None:
            raise EngineError(f"buildkitd exited with {daemon.returncode} before it listened")
        await anyio.sleep(SOCKET_POLL_SECONDS)


@contextlib.asynccontextmanager
async def _daemon(request: Request, workspace: Workspace) -> AsyncIterator[None]:
    log_path = anyio.Path(workspace.root / "buildkitd.log")
    argv = daemon_args(request, workspace)
    say(f"starting {' '.join(argv)}; its log is {log_path}")
    async with await anyio.open_file(log_path, "wb") as log:
        daemon = await anyio.open_process(
            argv, env=dict(workspace.env), stdin=subprocess.DEVNULL, stdout=log.wrapped, stderr=subprocess.STDOUT
        )
    async with daemon:
        try:
            with anyio.fail_after(START_SECONDS):
                await _wait_for_socket(socket_path(workspace), daemon)
            yield
        except BaseException:
            say(f"the last lines of {log_path}:")
            for line in (await log_path.read_text(errors="replace")).splitlines()[-30:]:
                say(f"  {line}")
            raise
        finally:
            with anyio.CancelScope(shield=True):
                # A daemon that exits between the check and the signal is gone, which is what the signal asks.
                with contextlib.suppress(ProcessLookupError):
                    if daemon.returncode is None:
                        daemon.send_signal(signal.SIGTERM)
                        with anyio.move_on_after(STOP_SECONDS):
                            await daemon.wait()
                    if daemon.returncode is None:
                        daemon.kill()
                await daemon.wait()


@dataclass(frozen=True, slots=True)
class BuildKit:
    @property
    def name(self) -> str:
        return "buildkit"

    async def build(self, request: Request, workspace: Workspace) -> None:
        digests = {name: manifest_digest(read_index(layout)) for name, layout in request.bases.items()}
        await anyio.Path(config_path(workspace)).write_text("")
        async with _daemon(request, workspace):
            try:
                await run(build_args(request, workspace, digests), workspace)
            finally:
                # Shielded and bounded: a failed build prunes too, and a prune that fails costs only the cache.
                with anyio.CancelScope(shield=True), anyio.move_on_after(PRUNE_SECONDS):
                    await _prune(request, workspace)


async def _prune(request: Request, workspace: Workspace) -> None:
    max_bytes = workspace.cache_max_bytes
    if max_bytes is None:
        max_bytes = await anyio.to_thread.run_sync(default_max_bytes, workspace.cache)
    try:
        await run(prune_args(request, workspace, max_bytes), workspace)
    except EngineError as e:
        say(f"the cache stays as it is: {e}")
