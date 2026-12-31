"""The SSH key files pynixd reads and writes: pinned keys, ``authorized_keys`` lines, and its own private keys.

Both directions of the reverse path pin keys: the acceptor names the
builder host keys it registers, the initiator names the controller
keys it serves. Each side reads OpenSSH public key files —
``authorized_keys`` format, several keys per file — and a missing file
raises instead of silently pinning nothing: an unreadable pin must
fail the component, never open it.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, cast

import asyncssh
import structlog

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from pathlib import Path

log = structlog.get_logger(__name__)

_APPLIED: Final = frozenset({"from", "command", "expiry-time"})
"""The options of a key line that apply; asyncssh applies ``from`` and ``expiry-time`` before it answers the others."""
_NOTHING_TO_LIMIT: Final = frozenset(
    {
        "restrict",
        *(f"{no}{what}" for no in ("", "no-") for what in ("agent-forwarding", "port-forwarding", "pty", "user-rc")),
        *("x11-forwarding", "no-x11-forwarding", "permitopen", "permitlisten", "tunnel", "environment"),
        *("no-touch-required", "principals"),
    }
)
"""Options about what a pynixd session never has, or that take a limit away: no effect here."""


@dataclass(frozen=True, slots=True)
class ListedKey:
    """What the line of an ``authorized_keys`` file that lists a key says of it."""

    command: str | None
    """Its forced command, which runs in place of the client's."""


def _refusal(options: Mapping[str, object]) -> str | None:
    """Why a key with these *options*, named in lower case, may not log in, or ``None``."""
    unapplied = sorted(options.keys() - _APPLIED - _NOTHING_TO_LIMIT)
    return f"pynixd does not apply {', '.join(unapplied)}" if unapplied else None


def listed_key(text: str, key: asyncssh.SSHKey, peer: str, path: Path) -> ListedKey | None:
    """The first line of *text*, an ``authorized_keys`` file, that admits *key* from *peer*; ``None`` without one.

    Each line stands alone, as for ``sshd``: one that does not parse, or refuses the key, leaves the others.
    """
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        try:
            options = asyncssh.import_authorized_keys(line).validate(key, peer, peer)
        except ValueError as error:
            log.warning("ssh_authorized_keys_unusable", path=str(path), line=number, error=str(error))
            continue
        if options is None:
            continue
        if (reason := _refusal(options)) is not None:
            log.warning("ssh_authorized_key_refused", path=str(path), line=number, reason=reason)
            continue
        return ListedKey(command=cast("str | None", options.get("command")))
    return None


def write_private_key(path: Path, key: asyncssh.SSHKey) -> None:
    """Write *key* to the new file *path*, for its owner alone. asyncssh's ``write_private_key`` takes the umask."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
        file.write(key.export_private_key())


def load_pinned_keys(paths: Iterable[Path]) -> list[asyncssh.SSHKey]:
    """Every key in every file of *paths*."""
    return [key for path in paths for key in asyncssh.read_public_key_list(str(path))]
