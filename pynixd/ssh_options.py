"""``NIX_SSHOPTS`` as lines of an OpenSSH config file: nixidae/nixidae#2307.

Nix adds its words to each ``ssh`` it starts (``addCommonSSHOpts``, ``ssh.cc:106``). pynixd starts none. A config file
that is read before the others does the same, because the first value of an option wins there too.

NIX-DEVIATION (#27): a port or a user in the store's URL wins over ``-p`` and ``-l``, where ``ssh`` takes the first one
on its command line, which is that of ``NIX_SSHOPTS``. One variable serves every store, and a URL names its own.
Measure a service that sets both, to reverse it.
"""

from __future__ import annotations

import getopt
import shlex
from dataclasses import dataclass
from typing import Final

from asyncssh.config import SSHClientConfig

_OPTIONS: Final = "1246ab:c:e:fgi:kl:m:no:p:qstvxAB:CD:E:F:GI:J:KL:MNO:PQ:R:S:TVw:W:XYy"
"""``ssh``'s own (``ssh.c``)."""
_KEYWORDS: Final = {
    "-b": "BindAddress",
    "-i": "IdentityFile",
    "-J": "ProxyJump",
    "-l": "User",
    "-p": "Port",
}
_FLAGS: Final = {
    "-4": "AddressFamily inet",
    "-6": "AddressFamily inet6",
    "-C": "Compression yes",
}
_NO_MATTER: Final = frozenset({"-E", "-T", "-a", "-k", "-n", "-q", "-v", "-x", "-y"})
"""They change what ``ssh`` prints, or turn off what pynixd never does."""
_UNREAD: Final = frozenset({"ciphers", "remotecommand", "requesttty", "serveralivecountmax", "serveraliveinterval"})
"""pynixd sets these itself on each connection (``store/ssh.py``)."""


@dataclass(frozen=True, slots=True)
class SSHOptions:
    """What ``NIX_SSHOPTS`` asks for."""

    lines: tuple[str, ...] = ()
    files: tuple[str, ...] | None = None
    """The config files that ``-F`` names in place of the user's and the host's."""
    without_effect: tuple[str, ...] = ()


def _keyword(name: str, value: str) -> str | None:
    """The config line for *name*, or ``None`` when nothing here reads it."""
    known = SSHClientConfig._handlers.keys() - SSHClientConfig._conditionals - _UNREAD  # noqa: SLF001 -- asyncssh lists its keywords nowhere else
    # The host key check reads this one (`store/ssh.py`); asyncssh does not know it.
    return f"{name} {value}" if name.lower() in known | {"stricthostkeychecking"} else None


def parse(words: str) -> SSHOptions:
    """Read *words*. Raises :exc:`ValueError` for what ``ssh`` refuses or a shell cannot split."""
    if "\n" in words:
        raise ValueError("a line break")
    try:
        found, rest = getopt.getopt(shlex.split(words), _OPTIONS)
    except getopt.GetoptError as error:
        raise ValueError(str(error)) from error
    lines: list[str] = []
    files: tuple[str, ...] | None = None
    without_effect = list(rest)
    for option, value in found:
        if option == "-F":
            files = () if value == "none" else (value,)
            continue
        line: str | None = None
        if option in _FLAGS:
            line = _FLAGS[option]
        elif option in _KEYWORDS:
            line = _keyword(_KEYWORDS[option], _quoted(value))
        elif option == "-o":
            line = _keyword(*_split(value))
        if line is not None:
            lines.append(line)
        elif option not in _NO_MATTER:
            without_effect.append(f"{option} {value}".strip())
    return SSHOptions(tuple(lines), files, tuple(without_effect))


def _quoted(value: str) -> str:
    return f'"{value}"' if " " in value else value


def _split(text: str) -> tuple[str, str]:
    """``Name=value`` or ``Name value``, as a line of a config file."""
    text = text.strip()
    end = next((i for i, char in enumerate(text) if char in " \t="), len(text))
    return text[:end], text[end:].lstrip(" \t").removeprefix("=").strip()
