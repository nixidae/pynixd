"""What every engine shares: the workspace it runs in, how it runs a program, and the interface it implements.

An engine turns a `Request` into an OCI layout at `request.out`. `layout.normalise` then makes that layout the
same whichever engine wrote it. A new engine is a class with `name` and `build`, added to `ENGINES` in
`__main__.py`; the Nix side names its programs in `executables`.
"""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final, Protocol

import anyio
import anyio.to_thread

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence

    from .request import Request

CACHE_VARIABLE: Final = "PYNIXD_CONTAINERFILE_CACHE"
"""The cache pynixd's `containerfile` plugin binds (`pynixd_store.builder.containerfile`). Unset on any other
store: the engine then keeps its layers in the build directory, and they go with it."""

CACHE_MAX_VARIABLE: Final = "PYNIXD_CONTAINERFILE_CACHE_MAX_BYTES"
"""The most the cache keeps after a build, which the plugin's `cache_max_bytes` sets. Unset: `default_max_bytes`."""

DEFAULT_MAX_PERCENT: Final = 80
DEFAULT_MAX_BYTES: Final = 100 * 10**9
"""BuildKit's own cap when nothing sets one: 80 % of the disk, at most 100 GB (`DetectDefaultGCCap`,
`cmd/buildkitd/config/gcpolicy_unix.go`). buildah has none, so both engines use BuildKit's."""

HOST_CA_FILE: Final = Path("/etc/ssl/certs/ca-certificates.crt")
"""Where a sandbox with the network finds the host's CA file, as a fixed-output build does. It wins over the
derivation's: a host behind an intercepting proxy names the proxy's CA there."""

SIGNATURE_POLICY: Final = '{"default": [{"type": "insecureAcceptAnything"}]}'
"""containers/image refuses to pull without a policy. Signatures are not checked: see `docs/design/containerfile.md`."""

REGISTRIES: Final = 'unqualified-search-registries = ["docker.io"]\nshort-name-mode = "permissive"\n'
"""`FROM ubuntu` means `docker.io/library/ubuntu`, as Docker and BuildKit read it."""


class EngineError(RuntimeError):
    """An engine or one of its programs failed."""


@dataclass(frozen=True, slots=True)
class Workspace:
    """Where an engine works: *root* goes with the build, *cache* stays for the next build of the slot."""

    root: Path
    cache: Path
    env: Mapping[str, str]
    """The environment of every program the engine runs."""
    cache_max_bytes: int | None = None
    """What the engine prunes its cache to after the build, or `None` for its own default."""

    @property
    def policy(self) -> Path:
        return self.root / "policy.json"

    @property
    def registries(self) -> Path:
        return self.root / "registries.conf"

    @property
    def containerfile(self) -> Path:
        """The request's Containerfile, alone in a directory: a store file's directory is `/nix/store`, which
        BuildKit's `dockerfile` context would then name."""
        return self.root / "containerfile" / "Containerfile"

    @classmethod
    def create(cls, request: Request, build_top: Path, environ: Mapping[str, str]) -> Workspace:
        root = build_top / "containerfile"
        cache_root = Path(environ[CACHE_VARIABLE]) if environ.get(CACHE_VARIABLE) else root / "cache"
        cache = cache_root / request.engine
        tmp = root / "tmp"
        for directory in (root, cache, tmp, root / "containerfile"):
            directory.mkdir(parents=True, exist_ok=True)
        workspace = cls(
            root,
            cache,
            environment(environ, root, tmp, request.ca_file, request.executables.values()),
            cache_max_bytes(environ),
        )
        workspace.policy.write_text(SIGNATURE_POLICY, encoding="utf-8")
        workspace.registries.write_text(REGISTRIES, encoding="utf-8")
        shutil.copyfile(request.containerfile, workspace.containerfile)
        return workspace


def cache_max_bytes(environ: Mapping[str, str]) -> int | None:
    text = environ.get(CACHE_MAX_VARIABLE)
    if not text:
        return None
    if not text.isdigit() or int(text) <= 0:
        raise EngineError(f"{CACHE_MAX_VARIABLE} must be a count of bytes above zero, not {text!r}")
    return int(text)


def default_max_bytes(cache: Path) -> int:
    """The cap for a cache on the disk of *cache* when the configuration sets none."""
    vfs = os.statvfs(cache)
    return min(vfs.f_blocks * vfs.f_frsize * DEFAULT_MAX_PERCENT // 100, DEFAULT_MAX_BYTES)


async def max_cache_bytes(workspace: Workspace) -> int:
    """What the engine prunes its cache to after the build."""
    if workspace.cache_max_bytes is not None:
        return workspace.cache_max_bytes
    return await anyio.to_thread.run_sync(default_max_bytes, workspace.cache)


def environment(
    environ: Mapping[str, str], home: Path, tmp: Path, ca_file: Path, executables: Iterable[Path]
) -> dict[str, str]:
    """The builder's environment for an engine's programs: its own home and temporary directory, a CA file, and
    each program's directory first on `PATH`.

    buildkitd 0.32 starts no OCI worker unless `runc` is on `PATH`, whatever `--oci-worker-binary` names:
    "skipping oci worker, as runc does not exist", measured.
    """
    ca = HOST_CA_FILE if HOST_CA_FILE.is_file() else ca_file
    directories = list(dict.fromkeys(str(path.parent) for path in executables))
    path = ":".join([*directories, *([environ["PATH"]] if environ.get("PATH") else [])])
    return {**environ, "HOME": str(home), "TMPDIR": str(tmp), "SSL_CERT_FILE": str(ca), "PATH": path}


def say(message: str) -> None:
    """A line of the builder's own in the build log, apart from the engine's."""
    print(f"pynixd-containerfile: {message}", file=sys.stderr, flush=True)


async def run(
    argv: Sequence[str | Path],
    workspace: Workspace,
    *,
    capture: bool = False,
    on_line: Callable[[str], None] | None = None,
) -> str:
    """Run *argv* to its end: its output goes to the build log, or with *capture* its stdout comes back.

    *on_line* also gets each line of its stdout, as the build log gets it.
    """
    words = [str(word) for word in argv]
    say(shlex.join(words))
    if on_line is not None:
        await _run_teed(words, workspace, on_line)
        return ""
    try:
        done = await anyio.run_process(
            words,
            env=dict(workspace.env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE if capture else None,
            stderr=None,
            check=False,
        )
    except OSError as e:
        raise EngineError(f"cannot run {words[0]}: {e.strerror}") from e
    if done.returncode != 0:
        raise EngineError(f"{Path(words[0]).name} exited with {done.returncode}")
    return done.stdout.decode() if capture else ""


async def _run_teed(words: list[str], workspace: Workspace, on_line: Callable[[str], None]) -> None:
    try:
        process = await anyio.open_process(
            words, env=dict(workspace.env), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=None
        )
    except OSError as e:
        raise EngineError(f"cannot run {words[0]}: {e.strerror}") from e
    async with process:
        if process.stdout is None:
            raise EngineError(f"{words[0]} has no stdout pipe")
        pending = b""
        async for chunk in process.stdout:
            sys.stdout.buffer.write(chunk)
            sys.stdout.buffer.flush()
            *lines, pending = (pending + chunk).split(b"\n")
            for line in lines:
                on_line(line.decode(errors="replace"))
        if pending:
            on_line(pending.decode(errors="replace"))
        returncode = await process.wait()
    if returncode != 0:
        raise EngineError(f"{Path(words[0]).name} exited with {returncode}")


def executable(request: Request, name: str) -> Path:
    path = request.executables.get(name)
    if path is None:
        raise EngineError(f"the derivation names no '{name}' in executables, which the {request.engine} engine runs")
    return path


class Engine(Protocol):
    @property
    def name(self) -> str:
        """The `engine` attribute of a derivation this engine builds."""
        ...

    async def build(self, request: Request, workspace: Workspace) -> None:
        """Build *request* and write its image as an OCI layout at `request.out`."""
        ...
