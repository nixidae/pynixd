"""pynixd's own settings on the SSH command line of an ``ssh-ng://`` client.

Nix's ``SSHStore::setOptions`` sends no ``SetOptions`` at all (``ssh-store.cc:92-99``), so an ``ssh-ng://`` client cannot
set an option on its daemon. It does choose the command: ``remote-program`` is split on whitespace and ``--stdio``
follows it (``ssh-store.cc:227-233``). A client writes
``ssh-ng://host?remote-program=nix-daemon%20--option%20pynixd-pool%20big``, and pynixd's SSH server reads the
``--option`` pairs here.

Only ``pynixd-`` names count. A Nix setting here would never reach an upstream daemon, and pynixd would read it in
some places only. Each one dropped gets a warning on the SSH channel's stderr, which the client prints.
"""

from __future__ import annotations

import shlex
from dataclasses import dataclass, field
from enum import StrEnum
from itertools import pairwise
from typing import TYPE_CHECKING

from .serde.auth import Role

if TYPE_CHECKING:
    from collections.abc import Mapping

PREFIX = "pynixd-"
"""huggorm's Nix sends an unregistered setting with this prefix in ``SetOptions`` (``nix-set-options-by-name.patch``)."""


FORCE_UNTRUSTED = "--force-untrusted"
"""``nix-daemon``'s flag that treats the client as untrusted (``daemon.cc``, ``runDaemon``). ``--force-trusted`` has no
effect: the client chooses the command."""


class PynixdOption(StrEnum):
    POOL = "pynixd-pool"
    """Comma-separated provisioning pools the session's builds run on, as ``pynixd-pool://NAME`` in ``builders``."""
    POOL_ONLY = "pynixd-pool-only"
    """A Nix boolean: the session's builds run on the pools that the session names, and never here."""

    RULE = "pynixd-rule"
    """A rule that decides about single builds, in the language of ``rules.plugin`` (:mod:`pynixd.routes`)."""
    ROUTE = "pynixd-route"
    """A second name of :attr:`RULE`. A session sends one of the two."""
    HOST_RULES = "pynixd-host-rules"
    """A Nix boolean: whether the rules of the host (``rules.files``) count for the session's builds. The setting
    ``rules.enabled`` is the default."""


TRUSTED_ONLY: frozenset[PynixdOption] = frozenset(PynixdOption)
"""Settings an untrusted client may not set: steering to a pool spends money, as ``builders`` does in Nix, and a rule runs
in pynixd's process. This is the whole check of a client's rule: a trusted client can become root in Nix anyway (docs/trust.md)."""


def renewed(earlier: Mapping[PynixdOption, str], later: Mapping[PynixdOption, str]) -> dict[PynixdOption, str]:
    """A session's options after it sent *later*: a rule under one name replaces an earlier one under the other."""
    names = {PynixdOption.RULE, PynixdOption.ROUTE}
    replaced = names if names & later.keys() else set()
    return {**{name: value for name, value in earlier.items() if name not in replaced}, **later}


_YES = frozenset({"true", "yes", "1"})
_NO = frozenset({"false", "no", "0"})


def said_yes(option: PynixdOption, value: str) -> bool:
    """*value* as Nix reads a boolean setting (``BaseSetting<bool>::parse``); raises :exc:`ValueError` for another word."""
    if value in _YES:
        return True
    if value in _NO:
        return False
    raise ValueError(f"Boolean setting '{option}' has invalid value '{value}'")


@dataclass(frozen=True, slots=True)
class CommandOptions:
    role: Role
    """The client's role, which :data:`FORCE_UNTRUSTED` lowers."""
    options: dict[PynixdOption, str] = field(default_factory=dict)
    warnings: tuple[str, ...] = ()


def parse_command(command: str, role: Role) -> CommandOptions:
    """The ``--option NAME VALUE`` pairs of *command* that a client of *role* may set, and a warning for each other."""
    if FORCE_UNTRUSTED in command.split():
        role = Role.USER
    try:
        words = shlex.split(command)
    except ValueError as exc:
        return CommandOptions(role, warnings=(f"ignoring the SSH command's settings: {exc}",))
    options: dict[PynixdOption, str] = {}
    warnings: list[str] = []
    if (store := _named_store(words)) not in (None, "auto", "daemon"):
        warnings.append(f"ignoring '--store {store}' on the SSH command: pynixd serves its own store only")
    i = 0
    while i < len(words):
        if words[i] != "--option":
            i += 1
            continue
        if i + 2 >= len(words):
            warnings.append("ignoring '--option' at the end of the SSH command: it needs a name and a value")
            break
        name, value = words[i + 1], words[i + 2]
        i += 3
        if not name.startswith(PREFIX):
            warnings.append(f"ignoring the setting '{name}' on the SSH command: pynixd reads only its own there")
            continue
        option = accept(name, role)
        if isinstance(option, Refusal):
            warnings.append(option.warning)
            continue
        options[option] = value
    return CommandOptions(role, options, tuple(warnings))


def _named_store(words: list[str]) -> str | None:
    """The value of ``--store``, which ``?remote-store=`` of an ``ssh-ng://`` URL adds (``ssh-store.cc:229``)."""
    for word, value in pairwise([*words, ""]):
        if word == "--store":
            return value
        if word.startswith("--store="):
            return word.removeprefix("--store=")
    return None


@dataclass(frozen=True, slots=True)
class Refusal:
    warning: str


def accept(name: str, role: Role) -> PynixdOption | Refusal:
    """The setting *name* names when a client of *role* may set it, or the warning that drops it."""
    try:
        option = PynixdOption(name)
    except ValueError:
        return Refusal(f"unknown setting '{name}'")
    if option in TRUSTED_ONLY and role < Role.ADMIN:
        # Nix's words for a restricted setting, `daemon.cc:292`.
        return Refusal(
            f"ignoring the client-specified setting '{name}', because it is a restricted setting and you are not"
            " a trusted user"
        )
    return option
