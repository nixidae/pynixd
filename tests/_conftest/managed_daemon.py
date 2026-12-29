"""ManagedDaemon: a `nix daemon` process a test runs over a test store, and its socket.

pynixd runs no daemon: a store it manages has none, and a relay talks to a daemon someone else runs. The tests run
this one as the reference that pynixd's answers are compared with (`reference_daemon.py`).
"""

from __future__ import annotations

import atexit
import contextlib
import json
import os
import shlex
import signal
import subprocess
import time
from collections import deque
from typing import TYPE_CHECKING

import anyio
import structlog

from pynixd.connection import Connection
from pynixd.line_reader import LineReader
from pynixd.unix_socket import open_unix_connection
from pynixd.wire import UnixNixReader, UnixNixWriter

if TYPE_CHECKING:
    from pathlib import Path

    from anyio.abc import ByteReceiveStream, Process

    from pynixd.store.local_host import LocalHost
    from pynixd_store.background import Background


log = structlog.get_logger(__name__)

# systemd's socket activation variables, which name the process they are for (`sd_listen_fds(3)`).
SOCKET_ACTIVATION = frozenset({"LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES"})

# How many lines of daemon output to keep for a start-up error message. Enough
# to carry a Nix error and the lines around it, and bounded because a daemon
# that runs for a week must not grow a list for a week.
_RECENT_OUTPUT_LINES = 50

_DAEMON_START_TIMEOUT = 30.0
"""Seconds to wait for a managed `nix-daemon` to bind and then accept.

**One budget for both steps, and it is generous.** The two waits had 10 s and
5 s, and the harder of the two had the shorter one: a socket file appears as
soon as `bind` returns, and `accept` needs the daemon to have finished its own
start-up. `main:multiple-outputs-substitute-failure` of the Nix functional
suite failed on the 5 s one while the rest of the suite loaded the machine,
and the test then reported nothing about its own subject. Issue #24.

A daemon that starts in the ordinary way binds and listens in milliseconds, so
a larger number costs nothing in the case that works. The loop leaves as soon
as the process dies, so a daemon that fails to start is still reported at
once, and not after the whole budget.
"""

_DAEMON_POLL_INTERVAL = 0.05
"""Seconds between two checks. It is the granularity, and not the budget."""


class ManagedDaemon:
    """A private `nix daemon` for *host*'s store, listening on *socket_path*.

    *background* runs the forwarder of the daemon's output; it is the owning store's.
    """

    def __init__(self, host: LocalHost, socket_path: Path, background: Background) -> None:
        self.host = host
        self.socket_path = socket_path
        self._background = background
        self.proc: Process | None = None
        self.ready: anyio.Event | None = None
        self._log_scope: anyio.CancelScope | None = None
        # The last lines the daemon wrote, for the error paths of `start`. Those used to call
        # `proc.stderr.read()`, but `_stream_output` holds a `readline()` on that same stream from the moment the
        # daemon starts, so the read raised "read() called while another coroutine is already waiting for incoming
        # data" and every startup failure reported that instead of its own cause.
        self._recent_output: deque[str] = deque(maxlen=_RECENT_OUTPUT_LINES)
        # Kill the daemon even if `stop` is never called.
        atexit.register(self._atexit_kill)

    async def start(self) -> None:
        """Spawn the daemon, once; concurrent callers wait for the first one's daemon to accept."""
        if self.proc is not None:
            if self.ready is not None:
                await self.ready.wait()
            return

        host = self.host
        socket_path = anyio.Path(self.socket_path)
        self.ready = anyio.Event()

        if await socket_path.exists():
            log.info("removing_stale_socket", socket_path=str(self.socket_path))
            await socket_path.unlink()

        await socket_path.parent.mkdir(parents=True, exist_ok=True)
        # NIX-DEFECT (#23): a Nix 2.36 worker chooses its store again, and `auto` with no state directory and a
        # daemon's socket is that daemon (`store-registration.cc:61`). Each worker is then a client of the next one,
        # without end: 166 workers ended a 3 GiB guest. The acceptor could give its worker the store it chose. Lillecarl/nix#456.
        await anyio.Path(host.layout.state_dir).mkdir(parents=True, exist_ok=True)

        cmd = [host.nix_bin, "daemon", *host.config_arguments(), "--log-format", "internal-json"]

        log.info(
            "spawning_managed_daemon",
            nix_bin=host.nix_bin,
            store_dir=str(host.layout.store_dir),
            real_store_dir=str(host.layout.real_store_dir),
            state_dir=str(host.layout.state_dir),
            relocated=host.layout.relocated,
            socket_path=str(self.socket_path),
            builder_frontend="NIX_CONFIG" in host.extra_env,
            cmd=shlex.join(cmd),
        )
        # Not pynixd's socket activation: a `nix daemon` that finds LISTEN_FDS for another pid exits with
        # "unexpected systemd environment variables" (measured, a second managed store under systemd).
        env = {name: value for name, value in os.environ.items() if name not in SOCKET_ACTIVATION}
        env.update(host.extra_env)
        env["NIX_DAEMON_SOCKET_PATH"] = str(self.socket_path)
        # A chroot store gets no name here, and Nix reads none. `--store
        # <root>` gives the store a rootDir, and `local-fs-store.hh:54-70`
        # then builds `<root>/nix/var/nix` and `<root>/nix/var/log/nix` from
        # that root and ignores NIX_DATA_DIR, NIX_LOG_DIR and NIX_STATE_DIR.
        # Setting the three was how issue nixidae/nixidae#210 started, and the values were
        # wrong as well: they said `<root>/var/nix`, without the `nix`
        # element that Nix puts there.
        #
        # A relocated store is the other case. It has no root, so the two
        # names below are the only way to say where its store and its state
        # are. Issue nixidae/nixidae#215.
        env.update(host.layout.daemon_environment())

        self.proc = await anyio.open_process(
            cmd,
            stdin=subprocess.DEVNULL,
            env=env,
            start_new_session=True,
        )

        if self.proc.stdout:
            self._log_scope = self._background.spawn(self._stream_output)

        # Wait for the socket file to appear.
        deadline = time.monotonic() + _DAEMON_START_TIMEOUT
        while not await socket_path.exists():
            if self.proc.returncode is not None:
                stderr_output = self._recent_output_text()
                raise RuntimeError(
                    f"Managed daemon exited early with code {self.proc.returncode} "
                    f"(pid={self.proc.pid}): {stderr_output!r}",
                )
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"Managed daemon did not create socket at {self.socket_path} "
                    f"within {_DAEMON_START_TIMEOUT:g}s (pid={self.proc.pid})",
                )
            await anyio.sleep(_DAEMON_POLL_INTERVAL)

        ready = self.ready
        if ready is None:
            raise RuntimeError("the daemon's ready event was not initialized")

        # The socket file is there, and the daemon may not be listening yet.
        deadline = time.monotonic() + _DAEMON_START_TIMEOUT
        while True:
            if self.proc.returncode is not None:
                stderr_output = self._recent_output_text()
                raise RuntimeError(
                    f"Managed daemon exited with code {self.proc.returncode} (pid={self.proc.pid}): {stderr_output!r}",
                )
            if await self._probe_socket():
                log.info("daemon_socket_ready", socket_path=str(self.socket_path))
                await anyio.sleep(_DAEMON_POLL_INTERVAL)
                ready.set()
                return
            if time.monotonic() >= deadline:
                break
            await anyio.sleep(_DAEMON_POLL_INTERVAL)

        stderr_output = self._recent_output_text()
        raise RuntimeError(
            f"Managed daemon socket not accepting connections at {self.socket_path} "
            f"within {_DAEMON_START_TIMEOUT:g}s (pid={self.proc.pid}): {stderr_output!r}",
        )

    def _recent_output_text(self) -> str:
        """The last lines the daemon wrote, for a start-up error message.

        Read from the buffer that `_stream_output` fills, and never from
        the stream. That forwarder holds a `readline()` on stdout and on stderr
        for as long as the daemon lives, so a second reader of either one gets
        `RuntimeError: read() called while another coroutine is already waiting
        for incoming data`. Each error path above used to do exactly that, so
        the only failure they could report was their own.
        """
        if not self._recent_output:
            return "(the daemon wrote nothing)"
        return "\n".join(self._recent_output)

    async def _stream_output(self) -> None:
        """Forward daemon stdout/stderr to structlog indefinitely."""
        if not self.proc or not self.proc.stdout or not self.proc.stderr:
            return

        async def _forward(stream: ByteReceiveStream, label: str) -> None:
            reader = LineReader(stream)
            while True:
                line = await reader.readline()
                if not line:
                    break
                decoded = line.decode(errors="replace").rstrip()
                self._recent_output.append(f"{label}: {decoded}")
                if decoded.startswith("@nix "):
                    try:
                        data = json.loads(decoded[5:])
                    except json.JSONDecodeError:
                        log.info(f"daemon_{label}", msg=decoded)
                        continue
                    log.info(
                        f"daemon_{data.pop('action', label)}",
                        nix_id=data.pop("id", None),
                        nix_level=data.pop("level", None),
                        nix_parent=data.pop("parent", None),
                        nix_text=data.pop("text", ""),
                        nix_type=data.pop("type", None),
                        nix_fields=data.pop("fields", None),
                        **data,
                    )
                else:
                    log.info(f"daemon_{label}", msg=decoded)

        async with anyio.create_task_group() as tg:
            tg.start_soon(_forward, self.proc.stdout, "stdout")
            tg.start_soon(_forward, self.proc.stderr, "stderr")

    async def _probe_socket(self) -> bool:
        """Perform a full daemon handshake to verify a live Nix daemon.

        Connects to socket_path, does the protocol handshake, and cleanly
        closes. Returns True only if a real Nix daemon responded.
        """
        try:
            link = await open_unix_connection(self.socket_path)
        except (ConnectionRefusedError, ConnectionResetError, FileNotFoundError, OSError):
            return False

        conn = Connection(
            UnixNixReader(link, identifier="probe"),
            UnixNixWriter(link, identifier="probe"),
            "probe",
            store_path=self.host.store_path,
        )
        try:
            await conn.connect()
        except (OSError, EOFError, ConnectionError):
            log.debug("probe_connection_failed", exc_info=True)
            with contextlib.suppress(Exception):
                await conn.close()
            return False
        await conn.close()
        return True

    async def stop(self) -> None:
        """Stop forwarding the output, then terminate the daemon process and the group it leads.

        The daemon is spawned with `start_new_session=True`, so its pid is
        its process group id and `os.killpg` reaches that group.

        **It does not reach the daemon's connection workers, and it cannot.**
        `nix/unix/daemon.cc` forks one worker for each accepted connection,
        and the first thing that worker does is `setsid()`. It is its own
        session leader from then on, in a group nothing here owns. The same
        call site sets `options.dieWithParent = false`, so Nix means the
        worker to outlive the daemon.

        Measured in the guest census: one `nix` worker with `ppid 1` after a
        run, holding a store under `/tmp`. Its argv[1] is the *client's* pid,
        which `daemon.cc` writes there for debugging, so it names a process
        that is already gone. Issue #36 carries the reproduction.

        A worker exits when it finishes what it is doing and reads EOF from
        its client. Nothing below makes that happen sooner.
        """
        if self._log_scope is not None:
            self._log_scope.cancel()
            self._log_scope = None
        # Unregister the atexit handler so we don't double-kill.
        with contextlib.suppress(ValueError):
            atexit.unregister(self._atexit_kill)

        if self.proc is None:
            return
        pid = self.proc.pid
        log.info("terminating_daemon_process_group", pid=pid)

        # The daemon's group. Its connection workers are not in it -- see
        # the docstring.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGTERM)

        try:
            with anyio.fail_after(5.0):
                await self.proc.wait()
        except TimeoutError:
            log.warning("daemon_sigterm_timeout_escalating_to_sigkill", pid=pid)
            with contextlib.suppress(ProcessLookupError):
                os.killpg(pid, signal.SIGKILL)

            # Final wait so the process is reaped
            with contextlib.suppress(TimeoutError, ProcessLookupError):
                with anyio.fail_after(2.0):
                    await self.proc.wait()

        self.proc = None
        self.ready = None

    def _atexit_kill(self) -> None:
        """Synchronous atexit handler to kill the daemon process group.
        This is called when the Python process exits without `stop()` having
        been invoked (e.g., unhandled exception, os._exit, or interpreter crash).
        """
        proc = self.proc
        if proc is None:
            return

        pid = proc.pid
        log.info("atexit_killing_daemon_process_group", pid=pid)

        # Best-effort SIGTERM then SIGKILL synchronously
        with contextlib.suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGTERM)

        # Very brief synchronous wait — atexit is synchronous, can't asyncio
        time.sleep(0.5)
        with contextlib.suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGKILL)
