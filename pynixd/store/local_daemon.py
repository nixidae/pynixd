"""A relay: the client of a Nix daemon that pynixd does not run, over its Unix socket."""

from __future__ import annotations

import functools
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.signature import Signature
from pynixd_store.signing import SecretKey, realisation_fingerprint
from pynixd_store.store_path import StorePath

from ..config import LocalSocketStoreSpec
from ..connection import Connection
from ..exceptions import BackendError
from ..session_options import DaemonHeader
from ..unix_socket import _SUN_PATH_MAX
from .daemon import DaemonStore
from .local_host import LocalHost
from .wire_methods import register_request

if TYPE_CHECKING:
    from pynixd_store.drv_parser import Derivation

    from ..serde import Realisation


log = structlog.get_logger(__name__)

SIGNED_ENTRY_SECONDS: Final = 60.0
"""A finished build waits for this entry, and a daemon whose database is locked can be silent for ever."""

# `_SUN_PATH_MAX` lives in `..unix_socket`, which owns the length policy:
# the guard below refuses what no connect can reach, and
# `open_unix_connection` reroutes the rest on Linux. `fixtures.py` and the
# length tests import the constant from here, so the name stays.
#
# **Nix binds a longer path and pynixd connects to it through
# `/proc/self/fd`.** Nix forks a helper that `chdir`s into the directory
# and binds the base name (`bindConnectProcHelper` in
# `src/libutil/unix/unix-domain-socket.cc`), so a store under a long path
# gets a working socket. Python has no such helper, and `socket.connect()`
# with the absolute path answers `OSError: AF_UNIX path too long`.
# Measured: a 129 byte path binds through `chdir` and refuses an absolute
# `connect`. Before the reroute, the socket file existed, a daemon's start-up probe
# could not reach it, and pynixd waited the whole budget and then reported
# `(the daemon wrote nothing)` -- which was true of the daemon and said
# nothing about the fault. Issue #44.


def _refuse_a_socket_path_python_cannot_reach(socket_path: Path) -> None:
    """Fail now, with the number, rather than after the start-up budget.

    The limit is a property of the path. On Linux a long
    path whose base name fits is reachable through ``/proc/self/fd``
    (:func:`open_unix_connection` does that), so only the rest is refused here.
    """
    measured = len(os.fsencode(str(socket_path)))
    if measured <= _SUN_PATH_MAX:
        return
    if sys.platform == "linux" and len(os.fsencode(socket_path.name)) <= _SUN_PATH_MAX:
        return
    raise RuntimeError(
        f"The socket path is {measured} bytes and a Unix socket takes {_SUN_PATH_MAX}: "
        f"{socket_path}. Nix binds such a path with a helper that chdirs, so the socket "
        "may exist and still be unreachable from here. Put the store somewhere shorter.",
    )


class LocalStore(LocalHost, DaemonStore):
    """Connects to a Nix daemon that pynixd does not run, via its Unix socket.

    An absolute :attr:`socket_path` names the daemon's socket. A relative one names
    the machine's daemon, which the spec allows only for the store at ``/``.
    """

    watches_silence = False
    """A host too busy for a handshake must not cut a client's collection."""

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        """Configure local daemon paths, socket management, and monitor."""
        super().__init__(spec)

        socket_path = spec.socket_path or Path("pynixd-nix")
        self._asks_for_signatures = False
        self.socket_path = socket_path if socket_path.is_absolute() else Path("/nix/var/nix/daemon-socket/socket")

    async def _prepare(self) -> None:
        """What :meth:`start` needs before the shared part: a daemon to talk to."""
        await self.ensure_daemon()

    @property
    def _features_from_config(self) -> bool:
        """True: the daemon builds what its nix.conf says, and pynixd probes no daemon it does not run."""
        return True

    async def ensure_daemon(self) -> None:
        """Refuse a daemon socket that is not there, or that no connect can reach."""
        _refuse_a_socket_path_python_cannot_reach(self.socket_path)
        if not await anyio.Path(self.socket_path).exists():
            raise RuntimeError(f"Nix daemon socket does not exist: {self.socket_path}")

    async def create_conn(self) -> Connection:
        """Connect to the Nix daemon via its Unix socket."""
        await self.ensure_daemon()
        return await self.unix_conn(self.socket_path, store_path=self.store_path)

    async def register_drv_output(
        self, realisation: Realisation, drv_path: StorePath, *, check_sigs: bool = True
    ) -> None:
        """Without *check_sigs*, an entry that the daemon refuses goes again, with a signature that it trusts there.

        Nix writes the entry of its own build with no check, in the daemon's process (``derivation-building-goal.cc:1381``
        of 2.36). A client's entry needs a trusted signature, from a trusted client too (``daemon.cc:1043``), so the
        daemon refuses what pynixd built elsewhere. ``require-sigs`` does not travel over a connection and
        ``trusted-public-keys`` does: pynixd signs with a key that only this process knows, and names it there. The
        daemon reads its keys once per connection, so a pooled one may know others, and would trust this one later.

        A daemon that does not trust pynixd ignores the setting and refuses the entry. nixidae/nixidae#2504.
        """
        if not self._asks_for_signatures or check_sigs:
            try:
                await super().register_drv_output(realisation, drv_path, check_sigs=check_sigs)
            except BackendError:
                if check_sigs or FEATURE_REALISATION_WITH_PATH not in self.features:
                    raise
            else:
                return
        if realisation.out_path is None:
            raise ValueError(f"realisation {realisation.id} has no output path")
        fingerprint = realisation_fingerprint(
            drv_path.name, realisation.id.output_name, StorePath(str(realisation.out_path)).name
        )
        signatures = [*realisation.signatures, Signature(self._own_key.sign_fingerprint(fingerprint))]
        request = register_request(realisation.model_copy(update={"signatures": signatures}), drv_path)
        options = DaemonHeader().request()
        options.overrides["extra-trusted-public-keys"] = self._own_key.public_key_string()
        with anyio.fail_after(SIGNED_ENTRY_SECONDS):
            conn = await self.open_hold()
            try:
                await conn.call(request, options=options, raise_on_error=True)
            finally:
                with anyio.CancelScope(shield=True):
                    await conn.close()
        # Nix 2.36 refuses each one and 2.35 none, so the next entry does not ask in vain.
        self._asks_for_signatures = True

    @functools.cached_property
    def _own_key(self) -> SecretKey:
        """Nobody else knows it and nobody is told of it, so its signature vouches for nothing to another store."""
        return SecretKey.generate("pynixd-relay")

    async def _read_derivation_without_file(self, drv_store_path: StorePath | str) -> Derivation | None:
        return await DaemonStore.read_derivation(self, drv_store_path)

    async def close(self) -> None:
        """Close the connections and stop the monitor. The daemon is not pynixd's to stop."""
        await super().close()
        if self.monitor:
            self.monitor.stop()
